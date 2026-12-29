package com.itplamen.digitalwallet.queryservice.unit.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletFundsEvent;
import com.itplamen.digitalwallet.queryservice.projector.WalletBalanceViewProjector;
import com.itplamen.digitalwallet.queryservice.projector.WithdrawalHistoryProjector;
import com.itplamen.digitalwallet.queryservice.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.queryservice.service.WalletFundsConsumerService;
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
class WalletFundsConsumerServiceTest {

    private static final BigDecimal AMOUNT = new BigDecimal("25.50");

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private WithdrawalHistoryProjector withdrawalHistoryProjector;
    @Mock
    private WalletBalanceViewProjector walletBalanceViewProjector;

    private final UUID eventId = UUID.randomUUID();
    private final WalletFundsEvent event = new WalletFundsEvent(
            UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), AMOUNT, "EUR",
            4, new BigDecimal("74.50"), Instant.parse("2026-01-01T10:00:00Z"));

    private WalletFundsConsumerService service;

    @BeforeEach
    void setUp() {
        service = new WalletFundsConsumerService(inboxMessageProcessor, withdrawalHistoryProjector, walletBalanceViewProjector);
        when(inboxMessageProcessor.process(eq(eventId), any(), any())).thenAnswer(invocation ->
                invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    @Test
    void addsReservedFundsInsideTheInbox() {
        when(withdrawalHistoryProjector.reserved(event)).thenReturn(Mono.empty());
        when(walletBalanceViewProjector.applyFunds(eq(event), eq(AMOUNT), any(Instant.class))).thenReturn(Mono.empty());

        StepVerifier.create(service.handleReserved(eventId, event)).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-funds-reserved"), any());
        verify(walletBalanceViewProjector).applyFunds(eq(event), eq(AMOUNT), any(Instant.class));
    }

    @Test
    void removesCapturedFundsFromTheReservedBalance() {
        when(withdrawalHistoryProjector.captured(event)).thenReturn(Mono.empty());
        when(walletBalanceViewProjector.applyFunds(eq(event), eq(AMOUNT.negate()), any(Instant.class))).thenReturn(Mono.empty());

        StepVerifier.create(service.handleCaptured(eventId, event)).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-funds-captured"), any());
        verify(walletBalanceViewProjector).applyFunds(eq(event), eq(AMOUNT.negate()), any(Instant.class));
    }

    @Test
    void removesReleasedFundsFromTheReservedBalance() {
        when(withdrawalHistoryProjector.released(event)).thenReturn(Mono.empty());
        when(walletBalanceViewProjector.applyFunds(eq(event), eq(AMOUNT.negate()), any(Instant.class))).thenReturn(Mono.empty());

        StepVerifier.create(service.handleReleased(eventId, event)).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq("query-funds-released"), any());
        verify(walletBalanceViewProjector).applyFunds(eq(event), eq(AMOUNT.negate()), any(Instant.class));
    }

    @Test
    void doesNotApplyTheBalanceWhenProjectingTheHistoryFails() {
        when(withdrawalHistoryProjector.reserved(event)).thenReturn(Mono.error(new IllegalStateException("mongo down")));

        StepVerifier.create(service.handleReserved(eventId, event)).expectErrorMessage("mongo down").verify();

        verify(walletBalanceViewProjector, never()).applyFunds(any(), any(), any());
    }
}
