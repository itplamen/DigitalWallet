package com.itplamen.digitalwallet.queryservice.dto;

import com.itplamen.digitalwallet.queryservice.entity.WalletBalanceView;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record BalanceResponse(
        UUID walletId,
        String currency,
        BigDecimal available,
        BigDecimal reserved,
        Instant updatedAt) {

    public static BalanceResponse from(WalletBalanceView view) {
        return new BalanceResponse(
                view.getId(), view.getCurrency(), view.getBalance(), view.getReservedBalance(), view.getUpdatedAt());
    }
}
