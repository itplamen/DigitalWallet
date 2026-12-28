package com.itplamen.digitalwallet.account.unit.service;

import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.event.AccountAggregateType;
import com.itplamen.digitalwallet.account.event.AccountEventType;
import com.itplamen.digitalwallet.account.event.AccountsRejectedEvent;
import com.itplamen.digitalwallet.account.event.DepositRequestedEvent;
import com.itplamen.digitalwallet.account.event.PaymentAccountRejectedEvent;
import com.itplamen.digitalwallet.account.event.TransferRequestedEvent;
import com.itplamen.digitalwallet.account.event.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.account.service.OutboxMessageService;
import com.itplamen.digitalwallet.account.service.OutboxMessageService.AccountCreatedEvent;
import com.itplamen.digitalwallet.account.service.OutboxMessageService.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxMessageServiceTest {

    @Mock
    private OutboxMessageWriter outboxMessageWriter;

    private OutboxMessageService outboxMessageService;

    @BeforeEach
    void setUp() {
        outboxMessageService = new OutboxMessageService(outboxMessageWriter);
        when(outboxMessageWriter.save(anyString(), any(UUID.class), anyString(), any())).thenReturn(Mono.empty());
    }

    @Test
    void savesAccountsValidatedForTheTransferAggregate() {
        TransferRequestedEvent event = new TransferRequestedEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("25.50"), "EUR");

        StepVerifier.create(outboxMessageService.saveAccountsValidated(event)).verifyComplete();

        verifySaved(AccountAggregateType.TRANSFER, event.id(), AccountEventType.ACCOUNTS_VALIDATED, event);
    }

    @Test
    void savesAccountsRejectedForTheTransferAggregate() {
        AccountsRejectedEvent event = new AccountsRejectedEvent(UUID.randomUUID(), "SOURCE_ACCOUNT_NOT_FOUND");

        StepVerifier.create(outboxMessageService.saveAccountsRejected(event)).verifyComplete();

        verifySaved(AccountAggregateType.TRANSFER, event.transferId(), AccountEventType.ACCOUNTS_REJECTED, event);
    }

    @Test
    void savesWithdrawalAccountValidatedWithPaymentAccountDetails() {
        WithdrawalRequestedEvent event = new WithdrawalRequestedEvent(UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("40"), "EUR");

        StepVerifier.create(outboxMessageService.saveWithdrawalAccountValidated(event)).verifyComplete();

        verifySaved(
                AccountAggregateType.TRANSFER,
                event.id(),
                AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED,
                new PaymentAccountValidatedEvent(event.accountId(), event.amount(), event.currency(), event.id()));
    }

    @Test
    void savesDepositAccountValidatedForThePaymentAggregate() {
        DepositRequestedEvent event = new DepositRequestedEvent(UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("40"), "EUR");

        StepVerifier.create(outboxMessageService.saveDepositAccountValidated(event)).verifyComplete();

        verifySaved(
                AccountAggregateType.PAYMENT,
                event.id(),
                AccountEventType.DEPOSIT_ACCOUNT_VALIDATED,
                new PaymentAccountValidatedEvent(event.accountId(), event.amount(), event.currency(), event.id()));
    }

    @Test
    void savesPaymentAccountRejectedForThePaymentAggregate() {
        PaymentAccountRejectedEvent event = new PaymentAccountRejectedEvent(UUID.randomUUID(), "ACCOUNT_NOT_FOUND");

        StepVerifier.create(outboxMessageService.savePaymentAccountRejected(event)).verifyComplete();

        verifySaved(AccountAggregateType.PAYMENT, event.paymentId(), AccountEventType.PAYMENT_ACCOUNT_REJECTED, event);
    }

    @Test
    void savesAccountCreatedForTheAccountAggregate() {
        Account account = Account.builder()
                .id(UUID.randomUUID())
                .email("customer@example.com")
                .customerName("Test Customer")
                .build();

        StepVerifier.create(outboxMessageService.saveAccountCreated(account)).verifyComplete();

        verifySaved(
                AccountAggregateType.ACCOUNT,
                account.getId(),
                AccountEventType.ACCOUNT_CREATED,
                new AccountCreatedEvent(account.getId(), "customer@example.com", "Test Customer"));
    }

    private void verifySaved(AccountAggregateType aggregateType, UUID aggregateId, AccountEventType eventType, Object payload) {
        verify(outboxMessageWriter).save(aggregateType.getAggregateType(), aggregateId, eventType.getEventType(), payload);
    }
}
