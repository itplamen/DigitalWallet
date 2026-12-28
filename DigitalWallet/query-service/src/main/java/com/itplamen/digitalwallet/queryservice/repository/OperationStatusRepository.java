package com.itplamen.digitalwallet.queryservice.repository;

import com.itplamen.digitalwallet.queryservice.entity.OperationStatus;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

import java.util.UUID;

public interface OperationStatusRepository extends ReactiveMongoRepository<OperationStatus, UUID> {
}
