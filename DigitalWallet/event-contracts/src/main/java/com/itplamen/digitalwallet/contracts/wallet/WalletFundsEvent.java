package com.itplamen.digitalwallet.contracts.wallet;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record WalletFundsEvent(
        UUID paymentId,
        UUID walletId,
        UUID accountId,
        BigDecimal amount,
        String currency,
        long walletVersion,
        BigDecimal balanceAfter,
        Instant occurredAt) { }
