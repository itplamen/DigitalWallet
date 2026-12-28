package com.itplamen.digitalwallet.wallet.event;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.wallet.entity.Wallet;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public final class WalletMovementEvents {

    private WalletMovementEvents() { }

    public static WalletMovementEvent transfer(
            UUID transferId, Wallet wallet, UUID counterpartyAccountId, BigDecimal amount, BigDecimal balanceDelta, Instant occurredAt) {
        return movement(transferId, null, wallet, counterpartyAccountId, amount, balanceDelta, occurredAt);
    }

    public static WalletMovementEvent deposit(UUID paymentId, Wallet wallet, BigDecimal amount, Instant occurredAt) {
        return movement(null, paymentId, wallet, null, amount, amount, occurredAt);
    }

    private static WalletMovementEvent movement(
            UUID transferId, UUID paymentId, Wallet wallet, UUID counterpartyAccountId,
            BigDecimal amount, BigDecimal balanceDelta, Instant occurredAt) {
        long currentVersion = wallet.getVersion() == null ? 0 : wallet.getVersion();

        return new WalletMovementEvent(
                transferId,
                paymentId,
                wallet.getId(),
                wallet.getAccountId(),
                counterpartyAccountId,
                amount,
                wallet.getCurrency(),
                currentVersion + 1,
                wallet.getBalance().add(balanceDelta),
                occurredAt);
    }
}
