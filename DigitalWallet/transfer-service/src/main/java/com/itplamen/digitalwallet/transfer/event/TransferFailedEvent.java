package com.itplamen.digitalwallet.transfer.event;

import java.math.BigDecimal;
import java.util.UUID;

public record TransferFailedEvent(
        UUID transferId,
        UUID sourceAccountId,
        UUID targetAccountId,
        BigDecimal amount,
        String currency,
        String reason) { }
