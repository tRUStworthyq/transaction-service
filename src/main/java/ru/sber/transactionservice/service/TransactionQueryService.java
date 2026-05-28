package ru.sber.transactionservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;
import ru.sber.transactionservice.model.TransactionResult;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class TransactionQueryService {

    private final StreamsBuilderFactoryBean factoryBean;

    public Map<String, Object> getTransactionsPage(int page, int size, String sortBy, String sortDirection) {
        List<TransactionResult> all = fetchAll();

        Comparator<TransactionResult> comparator = "amount".equalsIgnoreCase(sortBy)
                ? Comparator.comparing(TransactionResult::getAmount)
                : Comparator.comparingLong(TransactionResult::getTimestamp);

        if ("asc".equalsIgnoreCase(sortDirection)) {
            all.sort(comparator);
        } else {
            all.sort(comparator.reversed());
        }

        int total = all.size();
        int fromIndex = page * size;
        List<TransactionResult> content = fromIndex < total
                ? all.subList(fromIndex, Math.min(fromIndex + size, total))
                : List.of();
        return Map.of(
                "content", content,
                "page", page,
                "size", size,
                "totalElements", total
        );
    }

    private List<TransactionResult> fetchAll() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            log.warn("KafkaStreams not available for query, state: {}",
                    streams != null ? streams.state() : "null");
            return List.of();
        }
        try {
            ReadOnlyKeyValueStore<String, TransactionResult> store = streams.store(
                    StoreQueryParameters.fromNameAndType(
                            "transaction-results-store",
                            QueryableStoreTypes.keyValueStore()
                    )
            );
            List<TransactionResult> result = new ArrayList<>();
            try (KeyValueIterator<String, TransactionResult> iter = store.all()) {
                while (iter.hasNext()) {
                    result.add(iter.next().value);
                }
            }
            return result;
        } catch (InvalidStateStoreException e) {
            log.warn("State store not yet available: {}", e.getMessage());
            return List.of();
        }
    }
}
