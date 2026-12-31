package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.queryservice.entity.OperationStatus;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.WalletBalanceView;
import com.itplamen.digitalwallet.queryservice.exception.OperationNotFoundException;
import com.itplamen.digitalwallet.queryservice.repository.OperationStatusRepository;
import com.itplamen.digitalwallet.queryservice.repository.TransactionHistoryRepository;
import com.itplamen.digitalwallet.queryservice.repository.WalletBalanceViewRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Service
@RequiredArgsConstructor
public class QueryService {

    private static final Sort NEWEST_FIRST = Sort.by(Sort.Direction.DESC, "occurredAt", "id");

    private final WalletBalanceViewRepository walletBalanceViewRepository;
    private final TransactionHistoryRepository transactionHistoryRepository;
    private final OperationStatusRepository operationStatusRepository;

    public Flux<WalletBalanceView> balances(UUID accountId) {
        return walletBalanceViewRepository.findByAccountIdOrderByCurrency(accountId);
    }

    public Flux<TransactionHistory> transactions(UUID accountId, int page, int size) {
        return transactionHistoryRepository.findByAccountId(accountId, PageRequest.of(page, size, NEWEST_FIRST));
    }

    public Mono<OperationStatus> operation(UUID operationId) {
        return operationStatusRepository.findById(operationId)
                .switchIfEmpty(Mono.error(new OperationNotFoundException(operationId)));
    }
}
