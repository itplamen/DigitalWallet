package com.itplamen.digitalwallet.queryservice.repository;

import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

import java.util.UUID;

public interface TransactionHistoryRepository extends ReactiveMongoRepository<TransactionHistory, UUID> {
}
