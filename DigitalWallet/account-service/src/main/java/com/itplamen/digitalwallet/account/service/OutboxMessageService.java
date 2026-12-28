package com.itplamen.digitalwallet.account.service;

import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.event.AccountAggregateType;
import com.itplamen.digitalwallet.account.event.AccountEventType;
import com.itplamen.digitalwallet.account.event.AccountsRejectedEvent;
import com.itplamen.digitalwallet.account.event.DepositRequestedEvent;
import com.itplamen.digitalwallet.account.event.PaymentAccountRejectedEvent;
import com.itplamen.digitalwallet.account.event.TransferRequestedEvent;
import com.itplamen.digitalwallet.account.event.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OutboxMessageService {

    private final OutboxMessageWriter outboxMessageWriter;

    public Mono<Void> saveAccountsValidated(TransferRequestedEvent event) {
        return saveEvent(event.id(), AccountEventType.ACCOUNTS_VALIDATED, event);
    }

    public Mono<Void> saveAccountsRejected(AccountsRejectedEvent event) {
        return saveEvent(event.transferId(), AccountEventType.ACCOUNTS_REJECTED, event);
    }

    public Mono<Void> saveWithdrawalAccountValidated(WithdrawalRequestedEvent event) {
        return saveEvent(
                event.id(),
                AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED,
                new PaymentAccountValidatedEvent(
                        event.accountId(), event.amount(), event.currency(), event.id()));
    }

    public Mono<Void> saveDepositAccountValidated(DepositRequestedEvent event) {
        return saveEvent(
                event.id(),
                AccountEventType.DEPOSIT_ACCOUNT_VALIDATED,
                new PaymentAccountValidatedEvent(
                        event.accountId(), event.amount(), event.currency(), event.id()),
                AccountAggregateType.PAYMENT);
    }

    public Mono<Void> savePaymentAccountRejected(PaymentAccountRejectedEvent event) {
        return saveEvent(event.paymentId(), AccountEventType.PAYMENT_ACCOUNT_REJECTED, event, AccountAggregateType.PAYMENT);
    }

    public Mono<Void> saveAccountCreated(Account account) {
        return saveEvent(
                account.getId(),
                AccountEventType.ACCOUNT_CREATED,
                new AccountCreatedEvent(account.getId(), account.getEmail(), account.getCustomerName()),
                AccountAggregateType.ACCOUNT);
    }

    private Mono<Void> saveEvent(UUID transferId, AccountEventType eventType, Object payload) {
        return saveEvent(transferId, eventType, payload, AccountAggregateType.TRANSFER);
    }

    private Mono<Void> saveEvent(
            UUID aggregateId, AccountEventType eventType, Object payload, AccountAggregateType aggregateType) {
        return outboxMessageWriter.save(
                aggregateType.getAggregateType(), aggregateId, eventType.getEventType(), payload);
    }

    public record AccountCreatedEvent(UUID accountId, String email, String name) { }

    public record PaymentAccountValidatedEvent(
            UUID accountId,
            BigDecimal amount,
            String currency,
            UUID paymentId) { }
}
