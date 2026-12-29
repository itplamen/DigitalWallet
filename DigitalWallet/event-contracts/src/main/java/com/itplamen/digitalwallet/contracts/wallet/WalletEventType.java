package com.itplamen.digitalwallet.contracts.wallet;

public enum WalletEventType {

    WALLET_DEBITED("WalletDebited"),
    WALLET_CREDITED("WalletCredited"),
    FUNDS_RESERVED("FundsReserved"),
    FUNDS_CAPTURED("FundsCaptured"),
    FUNDS_RELEASED("FundsReleased");

    private final String eventType;

    WalletEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getEventType() {
        return eventType;
    }
}
