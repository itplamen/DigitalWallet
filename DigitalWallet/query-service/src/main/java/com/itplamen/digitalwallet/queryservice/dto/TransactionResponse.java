package com.itplamen.digitalwallet.queryservice.dto;

import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record TransactionResponse(
        UUID id,
        UUID walletId,
        TransactionType type,
        TransactionState status,
        BigDecimal amount,
        String currency,
        UUID counterpartyAccountId,
        UUID operationId,
        Instant occurredAt) {

    public static TransactionResponse from(TransactionHistory history) {
        return new TransactionResponse(
                history.getId(),
                history.getWalletId(),
                history.getType(),
                history.getStatus(),
                history.getAmount(),
                history.getCurrency(),
                history.getCounterpartyAccountId(),
                history.getReferenceId(),
                history.getOccurredAt());
    }
}
