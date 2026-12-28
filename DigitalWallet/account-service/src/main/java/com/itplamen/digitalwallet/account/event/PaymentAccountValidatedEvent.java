package com.itplamen.digitalwallet.account.event;

import java.math.BigDecimal;
import java.util.UUID;

public record PaymentAccountValidatedEvent(
        UUID accountId,
        BigDecimal amount,
        String currency,
        UUID paymentId) { }
