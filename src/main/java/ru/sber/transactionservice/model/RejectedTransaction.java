package ru.sber.transactionservice.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class RejectedTransaction {
    private String transactionId;
    private String userId;
    private BigDecimal amount;
    private TransactionType type;
    private String reason;
    private long timestamp;
}
