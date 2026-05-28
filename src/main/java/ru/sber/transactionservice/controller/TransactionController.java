package ru.sber.transactionservice.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import ru.sber.transactionservice.service.BalanceQueryService;
import ru.sber.transactionservice.service.TransactionQueryService;

import java.util.Map;

@RestController
@RequestMapping("/api/transactions")
@RequiredArgsConstructor
public class TransactionController {

    private final BalanceQueryService balanceQueryService;
    private final TransactionQueryService transactionQueryService;

    @GetMapping
    public ResponseEntity<Map<String, Object>> getTransactions(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "10") int size,
            @RequestParam(defaultValue = "date") String sort,
            @RequestParam(defaultValue = "desc") String direction
    ) {
        return ResponseEntity.ok(transactionQueryService.getTransactionsPage(page, size, sort, direction));
    }

    @GetMapping("/balances")
    public ResponseEntity<Map<String, Object>> getBalances(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "10") int size
    ) {
        return ResponseEntity.ok(balanceQueryService.getBalancesPage(page, size));
    }
}
