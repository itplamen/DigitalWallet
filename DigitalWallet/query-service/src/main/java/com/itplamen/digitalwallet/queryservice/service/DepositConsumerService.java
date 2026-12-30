package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.contracts.payment.DepositCompletedEvent;
import com.itplamen.digitalwallet.contracts.payment.DepositFailedEvent;
import com.itplamen.digitalwallet.contracts.payment.DepositRequestedEvent;
import com.itplamen.digitalwallet.queryservice.projector.OperationStatusProjector;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class DepositConsumerService {

    private static final String REQUESTED_CONSUMER = "query-deposit-requested";
    private static final String COMPLETED_CONSUMER = "query-deposit-completed";
    private static final String FAILED_CONSUMER = "query-deposit-failed";

    private final InboxMessageProcessor inboxMessageProcessor;
    private final OperationStatusProjector operationStatusProjector;

    public Mono<Void> handleRequested(UUID eventId, DepositRequestedEvent event) {
        return inboxMessageProcessor.process(eventId, REQUESTED_CONSUMER, () -> operationStatusProjector.depositRequested(
                        event.id(), event.accountId(), event.amount(), event.currency(), Instant.now()))
                .then();
    }

    public Mono<Void> handleCompleted(UUID eventId, DepositCompletedEvent event) {
        return inboxMessageProcessor.process(eventId, COMPLETED_CONSUMER, () -> operationStatusProjector.depositCompleted(
                        event.paymentId(), event.accountId(), event.amount(), event.currency(), Instant.now()))
                .then();
    }

    public Mono<Void> handleFailed(UUID eventId, DepositFailedEvent event) {
        return inboxMessageProcessor.process(eventId, FAILED_CONSUMER, () -> operationStatusProjector.depositFailed(
                        event.paymentId(), event.accountId(), event.amount(), event.currency(), event.reason(), Instant.now()))
                .then();
    }
}
