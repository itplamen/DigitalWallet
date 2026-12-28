package com.itplamen.digitalwallet.account.unit.event;

import com.itplamen.digitalwallet.account.event.AccountAggregateType;
import com.itplamen.digitalwallet.account.event.AccountEventType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class AccountEventTypeTest {

    @ParameterizedTest
    @CsvSource({
            "ACCOUNT_CREATED, AccountCreated",
            "ACCOUNTS_VALIDATED, AccountsValidated",
            "ACCOUNTS_REJECTED, AccountsRejected",
            "WITHDRAWAL_ACCOUNT_VALIDATED, WithdrawalAccountValidated",
            "DEPOSIT_ACCOUNT_VALIDATED, DepositAccountValidated",
            "PAYMENT_ACCOUNT_REJECTED, PaymentAccountRejected"})
    void eventTypesKeepTheNamesOtherServicesConsume(AccountEventType eventType, String wireName) {
        assertThat(eventType.getEventType()).isEqualTo(wireName);
    }

    @ParameterizedTest
    @CsvSource({
            "ACCOUNT, Account",
            "TRANSFER, Transfer",
            "PAYMENT, Payment"})
    void aggregateTypesKeepTheirStoredNames(AccountAggregateType aggregateType, String storedName) {
        assertThat(aggregateType.getAggregateType()).isEqualTo(storedName);
    }
}
