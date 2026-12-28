package com.itplamen.digitalwallet.contracts.wallet;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record WalletMovementEvent(
        UUID transferId,
        UUID paymentId,
        UUID walletId,
        UUID accountId,
        UUID counterpartyAccountId,
        BigDecimal amount,
        String currency,
        long walletVersion,
        BigDecimal balanceAfter,
        Instant occurredAt) { }
