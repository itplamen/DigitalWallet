package com.itplamen.digitalwallet.account.event;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

@Getter
@RequiredArgsConstructor
public enum AccountAggregateType {

    ACCOUNT("Account"),
    TRANSFER("Transfer"),
    PAYMENT("Payment");

    private final String aggregateType;
}
