package com.itplamen.digitalwallet.account.event;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

@Getter
@RequiredArgsConstructor
public enum AccountEventType {

    ACCOUNT_CREATED("AccountCreated"),
    ACCOUNTS_VALIDATED("AccountsValidated"),
    ACCOUNTS_REJECTED("AccountsRejected"),
    WITHDRAWAL_ACCOUNT_VALIDATED("WithdrawalAccountValidated"),
    DEPOSIT_ACCOUNT_VALIDATED("DepositAccountValidated"),
    PAYMENT_ACCOUNT_REJECTED("PaymentAccountRejected");

    private final String eventType;
}
