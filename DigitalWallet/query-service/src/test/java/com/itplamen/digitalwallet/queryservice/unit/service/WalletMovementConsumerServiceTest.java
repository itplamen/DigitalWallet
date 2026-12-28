package com.itplamen.digitalwallet.queryservice.unit.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.queryservice.projector.TransactionHistoryProjector;
import com.itplamen.digitalwallet.queryservice.projector.WalletBalanceViewProjector;
import com.itplamen.digitalwallet.queryservice.service.WalletMovementConsumerService;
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
class WalletMovementConsumerServiceTest {

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private TransactionHistoryProjector transactionHistoryProjector;
    @Mock
    private WalletBalanceViewProjector walletBalanceViewProjector;

    private final UUID eventId = UUID.randomUUID();
    private final WalletMovementEvent event = new WalletMovementEvent(
            UUID.randomUUID(), null, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
            new BigDecimal("25.50"), "EUR", 4, new BigDecimal("74.50"), Instant.parse("2026-01-01T10:00:00Z"));

    private WalletMovementConsumerService service;

    @BeforeEach
    void setUp() {
        service = new WalletMovementConsumerService(inboxMessageProcessor, transactionHistoryProjector, walletBalanceViewProjector);
        when(inboxMessageProcessor.process(eq(eventId), any(), any())).thenAnswer(invocation ->
                invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    @Test
    void projectsTheHistoryAndTheBalanceForADebitInsideTheInbox() {
        when(transactionHistoryProjector.debited(eventId, event)).thenReturn(Mono.empty());
        when(walletBalanceViewProjector.apply(eq(event), any(Instant.class))).thenReturn(Mono.empty());

        StepVerifier.create(service.handleDebited(eventId, event)).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-wallet-debited"), any());
        verify(transactionHistoryProjector).debited(eventId, event);
        verify(walletBalanceViewProjector).apply(eq(event), any(Instant.class));
    }

    @Test
    void projectsTheHistoryAndTheBalanceForACreditInsideTheInbox() {
        when(transactionHistoryProjector.credited(eventId, event)).thenReturn(Mono.empty());
        when(walletBalanceViewProjector.apply(eq(event), any(Instant.class))).thenReturn(Mono.empty());

        StepVerifier.create(service.handleCredited(eventId, event)).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-wallet-credited"), any());
        verify(transactionHistoryProjector).credited(eventId, event);
        verify(walletBalanceViewProjector).apply(eq(event), any(Instant.class));
    }

    @Test
    void doesNotApplyTheBalanceWhenProjectingTheHistoryFails() {
        when(transactionHistoryProjector.credited(eventId, event)).thenReturn(Mono.error(new IllegalStateException("mongo down")));

        StepVerifier.create(service.handleCredited(eventId, event)).expectErrorMessage("mongo down").verify();

        verify(walletBalanceViewProjector, never()).apply(any(), any());
    }
}
