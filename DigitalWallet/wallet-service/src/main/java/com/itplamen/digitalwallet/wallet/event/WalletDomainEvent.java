package com.itplamen.digitalwallet.wallet.event;

import java.math.BigDecimal;
import java.util.UUID;

public record WalletDomainEvent(
        UUID transferId,
        UUID walletId,
        UUID accountId,
        UUID counterpartyAccountId,
        BigDecimal amount,
        String currency) { }
