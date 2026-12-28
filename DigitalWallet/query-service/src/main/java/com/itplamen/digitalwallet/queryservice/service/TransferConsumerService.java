package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.contracts.transfer.TransferCompletedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferFailedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferRequestedEvent;
import com.itplamen.digitalwallet.queryservice.projector.OperationStatusProjector;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TransferConsumerService {

    private static final String REQUESTED_CONSUMER = "query-transfer-requested";
    private static final String COMPLETED_CONSUMER = "query-transfer-completed";
    private static final String FAILED_CONSUMER = "query-transfer-failed";

    private final InboxMessageProcessor inboxMessageProcessor;
    private final OperationStatusProjector operationStatusProjector;

    public Mono<Void> handleRequested(UUID eventId, TransferRequestedEvent event) {
        return inboxMessageProcessor.process(eventId, REQUESTED_CONSUMER, () -> operationStatusProjector.requested(
                        event.id(), event.sourceAccountId(), event.targetAccountId(), event.amount(), event.currency(), Instant.now()))
                .then();
    }

    public Mono<Void> handleCompleted(UUID eventId, TransferCompletedEvent event) {
        return inboxMessageProcessor.process(eventId, COMPLETED_CONSUMER, () -> operationStatusProjector.completed(
                        event.transferId(), event.sourceAccountId(), event.targetAccountId(), event.amount(), event.currency(), Instant.now()))
                .then();
    }

    public Mono<Void> handleFailed(UUID eventId, TransferFailedEvent event) {
        return inboxMessageProcessor.process(eventId, FAILED_CONSUMER, () -> operationStatusProjector.failed(
                        event.transferId(), event.sourceAccountId(), event.targetAccountId(), event.amount(), event.currency(), event.reason(), Instant.now()))
                .then();
    }
}
