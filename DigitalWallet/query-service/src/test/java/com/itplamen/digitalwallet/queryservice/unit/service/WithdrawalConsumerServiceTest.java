package com.itplamen.digitalwallet.queryservice.unit.service;

import com.itplamen.digitalwallet.contracts.payment.WithdrawalCompletedEvent;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalFailedEvent;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.queryservice.projector.OperationStatusProjector;
import com.itplamen.digitalwallet.queryservice.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.queryservice.service.WithdrawalConsumerService;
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
class WithdrawalConsumerServiceTest {

    private static final BigDecimal AMOUNT = new BigDecimal("25.50");

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private OperationStatusProjector operationStatusProjector;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    private WithdrawalConsumerService service;

    @BeforeEach
    void setUp() {
        service = new WithdrawalConsumerService(inboxMessageProcessor, operationStatusProjector);
        when(inboxMessageProcessor.process(eq(eventId), any(), any())).thenAnswer(invocation ->
                invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    @Test
    void projectsARequestedWithdrawalInsideTheInbox() {
        when(operationStatusProjector.withdrawalRequested(eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.handleRequested(eventId, new WithdrawalRequestedEvent(paymentId, accountId, AMOUNT, "EUR")))
                .verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-withdrawal-requested"), any());
        verify(operationStatusProjector).withdrawalRequested(eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), any(Instant.class));
    }

    @Test
    void projectsACompletedWithdrawalInsideTheInbox() {
        when(operationStatusProjector.withdrawalCompleted(eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.handleCompleted(eventId, new WithdrawalCompletedEvent(paymentId, accountId, AMOUNT, "EUR")))
                .verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-withdrawal-completed"), any());
        verify(operationStatusProjector).withdrawalCompleted(eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), any(Instant.class));
    }

    @Test
    void projectsAFailedWithdrawalWithItsReasonInsideTheInbox() {
        when(operationStatusProjector.withdrawalFailed(
                eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), eq("PAYOUT_DECLINED"), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.handleFailed(eventId,
                new WithdrawalFailedEvent(paymentId, accountId, AMOUNT, "EUR", "PAYOUT_DECLINED"))).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-withdrawal-failed"), any());
        verify(operationStatusProjector).withdrawalFailed(
                eq(paymentId), eq(accountId), eq(AMOUNT), eq("EUR"), eq("PAYOUT_DECLINED"), any(Instant.class));
    }

    @Test
    void propagatesAProjectionFailureSoTheInboxTransactionRollsBack() {
        when(operationStatusProjector.withdrawalCompleted(any(), any(), any(), any(), any()))
                .thenReturn(Mono.error(new IllegalStateException("mongo down")));

        StepVerifier.create(service.handleCompleted(eventId, new WithdrawalCompletedEvent(paymentId, accountId, AMOUNT, "EUR")))
                .expectErrorMessage("mongo down").verify();
    }
}
