package ru.sber.transactionservice.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class UserBalance {
    private String userId;
    private BigDecimal balance;
    private long transactionCount;
    private long lastUpdated;
}
