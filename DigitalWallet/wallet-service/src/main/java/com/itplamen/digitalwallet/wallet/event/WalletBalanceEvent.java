package com.itplamen.digitalwallet.wallet.event;

import java.math.BigDecimal;
import java.util.UUID;

public record WalletBalanceEvent(UUID transferId, UUID walletId, BigDecimal amount, String currency) { }
