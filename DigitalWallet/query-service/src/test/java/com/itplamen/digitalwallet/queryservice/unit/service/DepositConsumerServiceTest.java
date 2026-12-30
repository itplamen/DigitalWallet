package com.itplamen.digitalwallet.queryservice.unit.service;

import com.itplamen.digitalwallet.contracts.payment.DepositCompletedEvent;
import com.itplamen.digitalwallet.contracts.payment.DepositFailedEvent;
import com.itplamen.digitalwallet.contracts.payment.DepositRequestedEvent;
import com.itplamen.digitalwallet.queryservice.projector.OperationStatusProjector;
import com.itplamen.digitalwallet.queryservice.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.queryservice.service.DepositConsumerService;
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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DepositConsumerServiceTest {

    private static final BigDecimal AMOUNT = new BigDecimal("25.50");

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private OperationStatusProjector operationStatusProjector;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    private DepositConsumerService service;

    @BeforeEach
    void setUp() {
        service = new DepositConsumerService(inboxMessageProcessor, operationStatusProjector);
        when(inboxMessageProcessor.process(eq(eventId), any(), any())).thenAnswer(invocation ->
                invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    @Test
    void projectsARequestedDepositInsideTheInbox() {
        when(operationStatusProjector.depositRequested(eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.handleRequested(eventId, new DepositRequestedEvent(paymentId, accountId, AMOUNT, "EUR")))
                .verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-deposit-requested"), any());
        verify(operationStatusProjector).depositRequested(eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), any(Instant.class));
    }

    @Test
    void projectsACompletedDepositInsideTheInbox() {
        when(operationStatusProjector.depositCompleted(eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.handleCompleted(eventId, new DepositCompletedEvent(paymentId, accountId, AMOUNT, "EUR")))
                .verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-deposit-completed"), any());
        verify(operationStatusProjector).depositCompleted(eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), any(Instant.class));
    }

    @Test
    void projectsAFailedDepositWithItsReasonInsideTheInbox() {
        when(operationStatusProjector.depositFailed(
                eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), eq("WALLET_NOT_FOUND"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.handleFailed(eventId,
                new DepositFailedEvent(paymentId, accountId, AMOUNT, "EUR", "WALLET_NOT_FOUND"))).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-deposit-failed"), any());
        verify(operationStatusProjector).depositFailed(
                eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), eq("WALLET_NOT_FOUND"), any(Instant.class));
    }

    @Test
    void propagatesAProjectionFailureSoTheInboxTransactionRollsBack() {
        when(operationStatusProjector.depositCompleted(any(), any(), any(), any(), any()))
                .thenReturn(Mono.error(new IllegalStateException("mongo down")));

        StepVerifier.create(service.handleCompleted(eventId, new DepositCompletedEvent(paymentId, accountId, AMOUNT, "EUR")))
                .expectErrorMessage("mongo down").verify();
    }
}
