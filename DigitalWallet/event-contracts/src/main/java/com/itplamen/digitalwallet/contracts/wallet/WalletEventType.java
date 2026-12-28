package com.itplamen.digitalwallet.contracts.wallet;

public enum WalletEventType {

    WALLET_DEBITED("WalletDebited"),
    WALLET_CREDITED("WalletCredited");

    private final String eventType;

    WalletEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getEventType() {
        return eventType;
    }
}
