package com.itplamen.digitalwallet.queryservice.unit.service;

import com.itplamen.digitalwallet.contracts.transfer.TransferCompletedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferFailedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferRequestedEvent;
import com.itplamen.digitalwallet.queryservice.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.queryservice.service.OperationStatusUpdater;
import com.itplamen.digitalwallet.queryservice.service.TransferConsumerService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferConsumerServiceTest {

    private static final BigDecimal AMOUNT = new BigDecimal("25.50");

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private OperationStatusUpdater operationStatusUpdater;

    private final UUID eventId = UUID.randomUUID();
    private final UUID transferId = UUID.randomUUID();
    private final UUID sourceAccountId = UUID.randomUUID();
    private final UUID targetAccountId = UUID.randomUUID();

    @BeforeEach
    void runTheInboxOperation() {
        when(inboxMessageProcessor.process(eq(eventId), any(), any())).thenAnswer(invocation ->
                invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    @Test
    void projectsARequestedTransferAsPendingInsideTheInbox() {
        when(operationStatusUpdater.requested(eq(transferId), eq(sourceAccountId), eq(targetAccountId), eq(AMOUNT), eq("EUR"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(new TransferConsumerService(inboxMessageProcessor, operationStatusUpdater)
                .handleRequested(eventId, new TransferRequestedEvent(transferId, sourceAccountId, targetAccountId, AMOUNT, "EUR"))).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-transfer-requested"), any());
        verify(operationStatusUpdater).requested(eq(transferId), eq(sourceAccountId), eq(targetAccountId), eq(AMOUNT), eq("EUR"), any(Instant.class));
    }

    @Test
    void projectsACompletedTransferInsideTheInbox() {
        when(operationStatusUpdater.completed(eq(transferId), eq(sourceAccountId), eq(targetAccountId), eq(AMOUNT), eq("EUR"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(new TransferConsumerService(inboxMessageProcessor, operationStatusUpdater)
                .handleCompleted(eventId, new TransferCompletedEvent(transferId, sourceAccountId, targetAccountId, AMOUNT, "EUR"))).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-transfer-completed"), any());
        verify(operationStatusUpdater).completed(eq(transferId), eq(sourceAccountId), eq(targetAccountId), eq(AMOUNT), eq("EUR"), any(Instant.class));
        verify(operationStatusUpdater, never()).failed(any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    void projectsAFailedTransferWithItsReasonInsideTheInbox() {
        when(operationStatusUpdater.failed(eq(transferId), eq(sourceAccountId), eq(targetAccountId), eq(AMOUNT), eq("EUR"), eq("INSUFFICIENT_FUNDS"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(new TransferConsumerService(inboxMessageProcessor, operationStatusUpdater)
                .handleFailed(eventId, new TransferFailedEvent(transferId, sourceAccountId, targetAccountId, AMOUNT, "EUR", "INSUFFICIENT_FUNDS"))).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-transfer-failed"), any());
        verify(operationStatusUpdater).failed(eq(transferId), eq(sourceAccountId), eq(targetAccountId), eq(AMOUNT), eq("EUR"), eq("INSUFFICIENT_FUNDS"), any(Instant.class));
    }

    @Test
    void propagatesAProjectionFailureSoTheInboxTransactionRollsBack() {
        when(operationStatusUpdater.completed(any(), any(), any(), any(), any(), any())).thenReturn(Mono.error(new IllegalStateException("mongo down")));

        StepVerifier.create(new TransferConsumerService(inboxMessageProcessor, operationStatusUpdater)
                .handleCompleted(eventId, new TransferCompletedEvent(transferId, sourceAccountId, targetAccountId, AMOUNT, "EUR")))
                .expectErrorMessage("mongo down").verify();
    }
}
