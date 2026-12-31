package com.itplamen.digitalwallet.queryservice.repository;

import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import org.springframework.data.domain.Pageable;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import reactor.core.publisher.Flux;

import java.util.UUID;

public interface TransactionHistoryRepository extends ReactiveMongoRepository<TransactionHistory, UUID> {

    Flux<TransactionHistory> findByAccountId(UUID accountId, Pageable pageable);
}
