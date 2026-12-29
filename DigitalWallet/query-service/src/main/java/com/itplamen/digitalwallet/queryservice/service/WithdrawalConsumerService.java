package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.contracts.payment.WithdrawalCompletedEvent;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalFailedEvent;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.queryservice.projector.OperationStatusProjector;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class WithdrawalConsumerService {

    private static final String REQUESTED_CONSUMER = "query-withdrawal-requested";
    private static final String COMPLETED_CONSUMER = "query-withdrawal-completed";
    private static final String FAILED_CONSUMER = "query-withdrawal-failed";

    private final InboxMessageProcessor inboxMessageProcessor;
    private final OperationStatusProjector operationStatusProjector;

    public Mono<Void> handleRequested(UUID eventId, WithdrawalRequestedEvent event) {
        return inboxMessageProcessor.process(eventId, REQUESTED_CONSUMER, () -> operationStatusProjector.withdrawalRequested(
                        event.id(), event.accountId(), event.amount(), event.currency(), Instant.now()))
                .then();
    }

    public Mono<Void> handleCompleted(UUID eventId, WithdrawalCompletedEvent event) {
        return inboxMessageProcessor.process(eventId, COMPLETED_CONSUMER, () -> operationStatusProjector.withdrawalCompleted(
                        event.paymentId(), event.accountId(), event.amount(), event.currency(), Instant.now()))
                .then();
    }

    public Mono<Void> handleFailed(UUID eventId, WithdrawalFailedEvent event) {
        return inboxMessageProcessor.process(eventId, FAILED_CONSUMER, () -> operationStatusProjector.withdrawalFailed(
                        event.paymentId(), event.accountId(), event.amount(), event.currency(), event.reason(), Instant.now()))
                .then();
    }
}
