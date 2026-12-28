package com.itplamen.digitalwallet.queryservice.repository;

import com.itplamen.digitalwallet.queryservice.entity.WalletBalanceView;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

import java.util.UUID;

public interface WalletBalanceViewRepository extends ReactiveMongoRepository<WalletBalanceView, UUID> {
}
