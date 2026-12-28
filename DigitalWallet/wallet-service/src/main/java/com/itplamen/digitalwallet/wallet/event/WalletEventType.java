package com.itplamen.digitalwallet.wallet.event;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

@Getter
@RequiredArgsConstructor
public enum WalletEventType {

    WALLET_DEBITED("WalletDebited"),
    WALLET_CREDITED("WalletCredited"),
    WALLET_TRANSFER_SETTLED("WalletTransferSettled"),
    WALLET_TRANSFER_NOT_SETTLED("WalletTransferNotSettled"),
    DEPOSIT_WALLET_VALIDATED("DepositWalletValidated"),
    DEPOSIT_WALLET_REJECTED("DepositWalletRejected"),
    FUNDS_RESERVED("FundsReserved"),
    FUNDS_RESERVATION_FAILED("FundsReservationFailed"),
    FUNDS_CAPTURED("FundsCaptured"),
    FUNDS_RELEASED("FundsReleased");

    private final String eventType;
}
