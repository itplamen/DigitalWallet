package com.itplamen.digitalwallet.account.service;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.event.AccountsRejectedEvent;
import com.itplamen.digitalwallet.account.event.DepositRequestedEvent;
import com.itplamen.digitalwallet.account.event.PaymentAccountRejectedEvent;
import com.itplamen.digitalwallet.account.event.TransferRequestedEvent;
import com.itplamen.digitalwallet.account.event.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import io.r2dbc.postgresql.codec.Json;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OutboxMessageService {

    private final ObjectMapper objectMapper;
    private final OutboxMessageRepository outboxMessageRepository;

    public Mono<Void> saveAccountsValidated(TransferRequestedEvent event) {
        return saveEvent(event.id(), "AccountsValidated", event);
    }

    public Mono<Void> saveAccountsRejected(AccountsRejectedEvent event) {
        return saveEvent(event.transferId(), "AccountsRejected", event);
    }

    public Mono<Void> saveWithdrawalAccountValidated(WithdrawalRequestedEvent event) {
        return saveEvent(
                event.id(),
                "WithdrawalAccountValidated",
                new PaymentAccountValidatedEvent(
                        event.accountId(), event.amount(), event.currency(), event.id()));
    }

    public Mono<Void> saveDepositAccountValidated(DepositRequestedEvent event) {
        return saveEvent(
                event.id(),
                "DepositAccountValidated",
                new PaymentAccountValidatedEvent(
                        event.accountId(), event.amount(), event.currency(), event.id()),
                "Payment");
    }

    public Mono<Void> savePaymentAccountRejected(PaymentAccountRejectedEvent event) {
        return saveEvent(event.paymentId(), "PaymentAccountRejected", event, "Payment");
    }

    public Mono<Void> saveAccountCreated(Account account) {
        return saveEvent(
                account.getId(),
                "AccountCreated",
                new AccountCreatedEvent(account.getId(), account.getEmail(), account.getCustomerName()),
                "Account");
    }

    private Mono<Void> saveEvent(UUID transferId, String eventType, Object payload) {
        return saveEvent(transferId, eventType, payload, "Transfer");
    }

    private Mono<Void> saveEvent(UUID aggregateId, String eventType, Object payload, String aggregateType) {
        try {
            OutboxMessage message = OutboxMessage.builder()
                    .aggregateType(aggregateType)
                    .aggregateId(aggregateId.toString())
                    .eventType(eventType)
                    .payload(Json.of(objectMapper.writeValueAsString(payload)))
                    .createdAt(Instant.now())
                    .build();

            return outboxMessageRepository.save(message).then();
        } catch (JacksonException error) {
            return Mono.error(new IllegalStateException(
                    "Failed to serialize " + eventType + " event for aggregate " + aggregateId, error));
        }
    }

    public record AccountCreatedEvent(UUID accountId, String email, String name) { }

    public record PaymentAccountValidatedEvent(
            UUID accountId,
            BigDecimal amount,
            String currency,
            UUID paymentId) { }
}
