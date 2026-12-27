package com.itplamen.digitalwallet.transfer.event;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

@Getter
@RequiredArgsConstructor
public enum TransferEventType {

    TRANSFER_REQUESTED("TransferRequested"),
    TRANSFER_COMPLETED("TransferCompleted"),
    TRANSFER_FAILED("TransferFailed");

    private final String eventType;
}
