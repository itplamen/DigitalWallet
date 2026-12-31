package com.itplamen.digitalwallet.queryservice.controller;

import com.itplamen.digitalwallet.queryservice.dto.BalanceResponse;
import com.itplamen.digitalwallet.queryservice.dto.OperationResponse;
import com.itplamen.digitalwallet.queryservice.dto.TransactionResponse;
import com.itplamen.digitalwallet.queryservice.service.QueryService;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class QueryController {

    private final QueryService queryService;

    @GetMapping("/balances")
    public Flux<BalanceResponse> balances(@RequestParam UUID accountId) {
        return queryService.balances(accountId).map(BalanceResponse::from);
    }

    @GetMapping("/transactions")
    public Flux<TransactionResponse> transactions(
            @RequestParam UUID accountId,
            @RequestParam(defaultValue = "0") @Min(0) int page,
            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size) {
        return queryService.transactions(accountId, page, size).map(TransactionResponse::from);
    }

    @GetMapping("/operations/{operationId}")
    public Mono<OperationResponse> operation(@PathVariable UUID operationId) {
        return queryService.operation(operationId).map(OperationResponse::from);
    }
}
