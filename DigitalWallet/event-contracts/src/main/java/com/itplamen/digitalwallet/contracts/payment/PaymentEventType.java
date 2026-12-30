package com.itplamen.digitalwallet.contracts.payment;

public enum PaymentEventType {

    DEPOSIT_REQUESTED("DepositRequested"),
    DEPOSIT_COMPLETED("DepositCompleted"),
    DEPOSIT_FAILED("DepositFailed"),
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
