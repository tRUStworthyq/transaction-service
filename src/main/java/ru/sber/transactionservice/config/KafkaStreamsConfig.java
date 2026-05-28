package ru.sber.transactionservice.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import ru.sber.transactionservice.model.TransactionEvent;
import ru.sber.transactionservice.model.TransactionResult;
import ru.sber.transactionservice.model.TransactionStatus;
import ru.sber.transactionservice.model.TransactionType;
import ru.sber.transactionservice.model.UserBalance;

import java.io.IOException;
import java.math.BigDecimal;

@Slf4j
@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    @Value("${app.kafka.transaction-events-topic}")
    private String transactionEventsTopic;

    @Value("${app.kafka.transaction-results-topic}")
    private String transactionResultsTopic;

    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper()
                .findAndRegisterModules()
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(SerializationFeature.WRITE_DATE_TIMESTAMPS_AS_NANOSECONDS);
    }

    @Bean
    public StreamsBuilderFactoryBeanConfigurer streamsCustomizer() {
        return factoryBean -> factoryBean.setKafkaStreamsCustomizer(kafkaStreams -> {
            kafkaStreams.setStateListener((newState, oldState) ->
                    log.info("KafkaStreams state change: {} -> {}", oldState, newState));
            kafkaStreams.setUncaughtExceptionHandler(ex -> {
                log.error("KafkaStreams uncaught exception in thread:", ex);
                return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
            });
        });
    }

    @Bean
    public KStream<String, TransactionEvent> transactionStream(StreamsBuilder streamsBuilder, ObjectMapper mapper) {
        Serde<TransactionEvent> transactionSerde = buildSerde(TransactionEvent.class, mapper);
        Serde<UserBalance> balanceSerde = buildSerde(UserBalance.class, mapper);
        Serde<TransactionResult> resultSerde = buildSerde(TransactionResult.class, mapper);

        StoreBuilder<KeyValueStore<String, UserBalance>> balanceStore =
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore("user-balance-store"),
                        Serdes.String(),
                        balanceSerde
                );
        StoreBuilder<KeyValueStore<String, TransactionResult>> resultsStore =
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore("transaction-results-store"),
                        Serdes.String(),
                        resultSerde
                );
        streamsBuilder.addStateStore(balanceStore);
        streamsBuilder.addStateStore(resultsStore);

        KStream<String, TransactionEvent> stream = streamsBuilder
                .stream(transactionEventsTopic, Consumed.with(Serdes.String(), transactionSerde));

        stream
                .processValues(
                        () -> new FixedKeyProcessor<String, TransactionEvent, TransactionResult>() {
                            private FixedKeyProcessorContext<String, TransactionResult> ctx;
                            private KeyValueStore<String, UserBalance> balances;
                            private KeyValueStore<String, TransactionResult> results;

                            @Override
                            public void init(FixedKeyProcessorContext<String, TransactionResult> context) {
                                this.ctx = context;
                                this.balances = context.getStateStore("user-balance-store");
                                this.results = context.getStateStore("transaction-results-store");
                            }

                            @Override
                            public void process(FixedKeyRecord<String, TransactionEvent> record) {
                                String userId = record.key();
                                TransactionEvent event = record.value();

                                UserBalance current = balances.get(userId);
                                if (current == null) {
                                    current = new UserBalance(userId, BigDecimal.ZERO, 0L, 0L);
                                }

                                BigDecimal delta = event.getType() == TransactionType.DEBIT
                                        ? event.getAmount()
                                        : event.getAmount().negate();
                                BigDecimal newBalance = current.getBalance().add(delta);

                                TransactionResult result;
                                if (newBalance.compareTo(BigDecimal.ZERO) < 0) {
                                    log.warn("Rejected tx={} userId={} balance={} requested={} type={}",
                                            event.getTransactionId(), userId,
                                            current.getBalance(), event.getAmount(), event.getType());
                                    result = new TransactionResult(
                                            event.getTransactionId(), userId,
                                            event.getAmount(), event.getType(), event.getSource(),
                                            TransactionStatus.REJECTED, "INSUFFICIENT_FUNDS",
                                            current.getBalance(), event.getTimestamp()
                                    );
                                } else {
                                    UserBalance updated = new UserBalance(
                                            userId, newBalance,
                                            current.getTransactionCount() + 1,
                                            event.getTimestamp()
                                    );
                                    balances.put(userId, updated);
                                    log.debug("Accepted tx={} userId={} newBalance={}",
                                            event.getTransactionId(), userId, newBalance);
                                    result = new TransactionResult(
                                            event.getTransactionId(), userId,
                                            event.getAmount(), event.getType(), event.getSource(),
                                            TransactionStatus.ACCEPTED, null,
                                            newBalance, event.getTimestamp()
                                    );
                                }

                                results.put(event.getTransactionId(), result);
                                ctx.forward(record.withValue(result));
                            }
                        },
                        Named.as("balance-validator"),
                        "user-balance-store", "transaction-results-store"
                )
                .to(transactionResultsTopic, Produced.with(Serdes.String(), resultSerde));

        return stream;
    }

    private static <T> Serde<T> buildSerde(Class<T> clazz, ObjectMapper mapper) {
        Serializer<T> serializer = (topic, data) -> {
            try {
                return mapper.writeValueAsBytes(data);
            } catch (JsonProcessingException e) {
                throw new RuntimeException("Serialization failed for " + clazz.getSimpleName(), e);
            }
        };
        Deserializer<T> deserializer = (topic, data) -> {
            if (data == null) return null;
            try {
                return mapper.readValue(data, clazz);
            } catch (IOException e) {
                throw new RuntimeException("Deserialization failed for " + clazz.getSimpleName(), e);
            }
        };
        return Serdes.serdeFrom(serializer, deserializer);
    }
}
