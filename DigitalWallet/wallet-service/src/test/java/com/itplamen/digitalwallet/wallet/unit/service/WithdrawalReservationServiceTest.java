package com.itplamen.digitalwallet.wallet.unit.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletFundsEvent;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.FundsReservationFailedEvent;
import com.itplamen.digitalwallet.wallet.event.FundsReservedEvent;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.repository.ReservationRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import com.itplamen.digitalwallet.wallet.service.WalletEventStore;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import com.itplamen.digitalwallet.wallet.service.WithdrawalReservationService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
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
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WithdrawalReservationServiceTest {

    private static final String CONSUMER = "wallet-withdrawal-account-validated";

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
    private WithdrawalReservationService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @ParameterizedTest(name = "balance {0}, currency {1}")
    @CsvSource({"100, EUR", "25.50, EUR", "100, eur"})
    void reservesFundsAndStoresFundsReserved(String balance, String currency) {
        Wallet wallet = wallet("EUR", balance);
        BigDecimal amount = new BigDecimal("25.50");
        FundsReservedEvent reserved = new FundsReservedEvent(paymentId, wallet.getId(), accountId, amount, "EUR");
        runsOperation();
        when(reservationRepository.findByPaymentId(paymentId)).thenReturn(Mono.empty());
        when(walletRepository.findByAccountId(accountId)).thenReturn(Flux.just(wallet("USD", "0"), wallet));
        when(walletEventStore.apply(eq(wallet), eq(WalletEventType.FUNDS_RESERVED), eq(reserved), eq(amount.negate()), any()))
                .thenReturn(Mono.empty());
        when(reservationRepository.insertActive(any(), eq(wallet.getId()), eq(paymentId), eq(amount), any()))
                .thenReturn(Mono.just(1));
        when(walletOutboxService.save(eq(paymentId), eq(WalletEventType.FUNDS_RESERVED), any(WalletFundsEvent.class), any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.reserveFunds(eventId, validated(currency))).verifyComplete();

        InOrder inOrder = inOrder(walletEventStore, reservationRepository, walletOutboxService);
        inOrder.verify(walletEventStore).apply(any(), any(), any(), any(), any());
        inOrder.verify(reservationRepository).insertActive(any(), any(), any(), any(), any());
        ArgumentCaptor<WalletFundsEvent> published = ArgumentCaptor.forClass(WalletFundsEvent.class);
        ArgumentCaptor<Instant> publishedAt = ArgumentCaptor.forClass(Instant.class);
        inOrder.verify(walletOutboxService).save(any(), any(), published.capture(), publishedAt.capture());
        assertThat(published.getValue()).isEqualTo(new WalletFundsEvent(
                paymentId, wallet.getId(), wallet.getAccountId(), amount, "EUR",
                wallet.getVersion() + 1, wallet.getBalance().subtract(amount), publishedAt.getValue()));
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.reserveFunds(eventId, validated("EUR"))).verifyComplete();

        verifyNoInteractions(reservationRepository, walletRepository, walletEventStore, walletOutboxService);
    }

    @Test
    void doesNotReserveTwiceForTheSamePayment() {
        runsOperation();
        when(reservationRepository.findByPaymentId(paymentId))
                .thenReturn(Mono.just(Reservation.builder().paymentId(paymentId).build()));

        StepVerifier.create(service.reserveFunds(eventId, validated("EUR"))).verifyComplete();

        verifyNoInteractions(walletRepository, walletEventStore, walletOutboxService);
    }

    @ParameterizedTest(name = "{3}")
    @CsvSource({
            "NONE, 0,     EUR,  WALLET_NOT_FOUND",
            "USD,  100,   EUR,  CURRENCY_MISMATCH",
            "EUR,  25.49, EUR,  INSUFFICIENT_FUNDS",
            "EUR,  100,   EURO, INVALID_CURRENCY"})
    void storesOnlyFundsReservationFailedWhenAValidationFails(
            String walletCurrency, String balance, String requestedCurrency, String reason) {
        runsOperation();
        when(reservationRepository.findByPaymentId(paymentId)).thenReturn(Mono.empty());
        if (!reason.equals("INVALID_CURRENCY")) {
            when(walletRepository.findByAccountId(accountId)).thenReturn(walletCurrency.equals("NONE")
                    ? Flux.empty()
                    : Flux.just(wallet(walletCurrency, balance)));
        }
        when(walletOutboxService.save(
                eq(paymentId),
                eq(WalletEventType.FUNDS_RESERVATION_FAILED),
                eq(new FundsReservationFailedEvent(paymentId, reason)),
                any(Instant.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.reserveFunds(eventId, validated(requestedCurrency))).verifyComplete();

        verifyNoInteractions(walletEventStore);
        verify(reservationRepository, never()).insertActive(any(), any(), any(), any(), any());
    }

    private void runsOperation() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private PaymentAccountValidatedEvent validated(String currency) {
        return new PaymentAccountValidatedEvent(accountId, new BigDecimal("25.50"), currency, paymentId);
    }

    private Wallet wallet(String currency, String balance) {
        return Wallet.builder()
                .id(UUID.randomUUID())
                .accountId(accountId)
                .currency(currency)
                .balance(new BigDecimal(balance))
                .version(0L)
                .build();
    }
}
