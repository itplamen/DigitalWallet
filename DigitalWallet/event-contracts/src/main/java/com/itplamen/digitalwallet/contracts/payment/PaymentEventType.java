package com.itplamen.digitalwallet.contracts.payment;

public enum PaymentEventType {

    WITHDRAWAL_REQUESTED("WithdrawalRequested"),
    WITHDRAWAL_COMPLETED("WithdrawalCompleted"),
    WITHDRAWAL_FAILED("WithdrawalFailed");

    private final String eventType;

    PaymentEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getEventType() {
        return eventType;
    }
}
