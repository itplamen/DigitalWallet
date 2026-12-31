package com.itplamen.digitalwallet.queryservice.dto;

import com.itplamen.digitalwallet.queryservice.entity.OperationKind;
import com.itplamen.digitalwallet.queryservice.entity.OperationState;
import com.itplamen.digitalwallet.queryservice.entity.OperationStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OperationResponse(
        UUID operationId,
        OperationKind kind,
        OperationState status,
        String failureReason,
        BigDecimal amount,
        String currency,
        UUID sourceAccountId,
        UUID targetAccountId,
        Instant createdAt,
        Instant updatedAt) {

    public static OperationResponse from(OperationStatus operation) {
        return new OperationResponse(
                operation.getId(),
                operation.getKind(),
                operation.getStatus(),
                operation.getFailureReason(),
                operation.getAmount(),
                operation.getCurrency(),
                operation.getSourceAccountId(),
                operation.getTargetAccountId(),
                operation.getCreatedAt(),
                operation.getUpdatedAt());
    }
}
