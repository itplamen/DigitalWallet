package com.itplamen.digitalwallet.contracts.transfer;

public enum TransferEventType {

    TRANSFER_REQUESTED("TransferRequested"),
    TRANSFER_COMPLETED("TransferCompleted"),
    TRANSFER_FAILED("TransferFailed");

    private final String eventType;

    TransferEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getEventType() {
        return eventType;
    }
}
