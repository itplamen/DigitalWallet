package com.itplamen.digitalwallet.contracts.payment;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record WithdrawalFailedEvent(
        UUID paymentId,
        UUID accountId,
        BigDecimal amount,
        String currency,
        String reason) { }
