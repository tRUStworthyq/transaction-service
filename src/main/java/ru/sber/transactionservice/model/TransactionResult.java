package ru.sber.transactionservice.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class TransactionResult {
    private String transactionId;
    private String userId;
    private BigDecimal amount;
    private TransactionType type;
    private TransactionSource source;
    private TransactionStatus status;
    private String rejectionReason;
    private BigDecimal balanceAfter;
    private long timestamp;
}
