package com.itplamen.digitalwallet.wallet.unit.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletFundsEvent;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.FundsCapturedEvent;
import com.itplamen.digitalwallet.wallet.event.PayoutSucceededEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.repository.ReservationRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import com.itplamen.digitalwallet.wallet.service.FundsCaptureService;
import com.itplamen.digitalwallet.wallet.service.WalletEventStore;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FundsCaptureServiceTest {

    private static final String CONSUMER = "wallet-payout-succeeded";

    @Mock
    private WalletRepository walletRepository;
    @Mock
    private WalletEventStore walletEventStore;
    @Mock
    private WalletOutboxService walletOutboxService;
    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private ReservationRepository reservationRepository;

    @InjectMocks
    private FundsCaptureService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final Wallet wallet = Wallet.builder()
            .id(UUID.randomUUID())
            .accountId(UUID.randomUUID())
            .currency("EUR")
            .balance(new BigDecimal("74.50"))
            .version(1L)
            .build();

    @Test
    void capturesTheReservationAndStoresFundsCapturedWithoutChangingTheBalance() {
        BigDecimal amount = new BigDecimal("25.50");
        FundsCapturedEvent captured = new FundsCapturedEvent(paymentId, wallet.getId(), wallet.getAccountId(), amount, "EUR");
        runsOperation();
        when(reservationRepository.findByPaymentId(paymentId)).thenReturn(Mono.just(reservation(ReservationStatus.ACTIVE)));
        when(walletRepository.getById(wallet.getId())).thenReturn(Mono.just(wallet));
        when(walletEventStore.apply(eq(wallet), eq(WalletEventType.FUNDS_CAPTURED), eq(captured), eq(BigDecimal.ZERO), any()))
                .thenReturn(Mono.empty());
        when(reservationRepository.complete(eq(paymentId), eq(ReservationStatus.CAPTURED), any())).thenReturn(Mono.just(1));
        when(walletOutboxService.save(eq(paymentId), eq(WalletEventType.FUNDS_CAPTURED), any(WalletFundsEvent.class), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.captureFunds(eventId, new PayoutSucceededEvent(paymentId))).verifyComplete();

        InOrder inOrder = inOrder(walletEventStore, reservationRepository, walletOutboxService);
        inOrder.verify(walletEventStore).apply(any(), any(), any(), any(), any());
        inOrder.verify(reservationRepository).complete(any(), any(), any());
        ArgumentCaptor<WalletFundsEvent> published = ArgumentCaptor.forClass(WalletFundsEvent.class);
        ArgumentCaptor<Instant> publishedAt = ArgumentCaptor.forClass(Instant.class);
        inOrder.verify(walletOutboxService).save(any(), any(), published.capture(), publishedAt.capture());
        assertThat(published.getValue()).isEqualTo(new WalletFundsEvent(
                paymentId, wallet.getId(), wallet.getAccountId(), amount, "EUR",
                wallet.getVersion() + 1, wallet.getBalance(), publishedAt.getValue()));
    }

    @ParameterizedTest
    @EnumSource(value = ReservationStatus.class, names = "ACTIVE", mode = EnumSource.Mode.EXCLUDE)
    void doesNotCaptureAReservationThatIsNotActive(ReservationStatus status) {
        runsOperation();
        when(reservationRepository.findByPaymentId(paymentId)).thenReturn(Mono.just(reservation(status)));

        StepVerifier.create(service.captureFunds(eventId, new PayoutSucceededEvent(paymentId))).verifyComplete();

        verifyNoInteractions(walletRepository, walletEventStore, walletOutboxService);
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.captureFunds(eventId, new PayoutSucceededEvent(paymentId))).verifyComplete();

        verifyNoInteractions(reservationRepository, walletRepository, walletEventStore, walletOutboxService);
    }

    private void runsOperation() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private Reservation reservation(ReservationStatus status) {
        return Reservation.builder()
                .paymentId(paymentId)
                .walletId(wallet.getId())
                .amount(new BigDecimal("25.50"))
                .status(status)
                .build();
    }
}
