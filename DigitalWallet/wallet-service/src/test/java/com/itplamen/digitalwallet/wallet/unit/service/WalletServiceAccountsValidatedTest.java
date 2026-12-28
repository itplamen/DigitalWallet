package com.itplamen.digitalwallet.wallet.unit.service;

import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.AccountsValidatedEvent;
import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.wallet.event.WalletDomainEvent;
import com.itplamen.digitalwallet.wallet.event.WalletTransferOutcomeEvent;
import com.itplamen.digitalwallet.wallet.repository.ReservationRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import com.itplamen.digitalwallet.wallet.service.WalletEventStore;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import com.itplamen.digitalwallet.wallet.service.WalletService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;

@ExtendWith(MockitoExtension.class)
class WalletServiceAccountsValidatedTest {

    private static final String CONSUMER = "wallet-accounts-validated";
    private static final UUID EVENT_ID = UUID.randomUUID();

    @Mock
    private WalletRepository walletRepository;
    @Mock
    private WalletEventStore walletEventStore;
    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private ReservationRepository reservationRepository;
    @Mock
    private WalletOutboxService walletOutboxService;

    private WalletService walletService;
    private UUID transferId;
    private UUID sourceAccountId;
    private UUID targetAccountId;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        walletService = new WalletService(
                walletRepository, walletEventStore, inboxMessageProcessor, reservationRepository, walletOutboxService);
        transferId = UUID.randomUUID();
        sourceAccountId = UUID.randomUUID();
        targetAccountId = UUID.randomUUID();

        lenient().when(inboxMessageProcessor.process(eq(EVENT_ID), eq(CONSUMER), any())).thenAnswer(invocation -> {
            Supplier<Mono<Void>> operation = invocation.getArgument(2);
            return operation.get();
        });
        lenient().when(walletOutboxService.save(any(UUID.class), any(WalletEventType.class), any(), any(Instant.class))).thenReturn(Mono.empty());
    }

    @Test
    void doesNothingWhenEventWasAlreadyConsumed() {
        when(inboxMessageProcessor.process(eq(EVENT_ID), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR"))).verifyComplete();

        verifyNoInteractions(reservationRepository, walletRepository, walletEventStore, walletOutboxService);
    }

    @Test
    void skipsTransferThatAlreadyHasAReservation() {
        when(reservationRepository.findByPaymentId(transferId)).thenReturn(Mono.just(reservation(UUID.randomUUID())));

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR"))).verifyComplete();

        verify(reservationRepository).findByPaymentId(transferId);
        verifyNoInteractions(walletRepository, walletEventStore, walletOutboxService);
    }

    @Test
    void movesOnToSettlementWhenNoReservationExistsYet() {
        when(reservationRepository.findByPaymentId(transferId)).thenReturn(Mono.empty());
        when(walletRepository.findByTransferAccounts(sourceAccountId, targetAccountId)).thenReturn(Flux.empty());

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR"))).verifyComplete();

        verify(walletRepository).findByTransferAccounts(sourceAccountId, targetAccountId);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidPayloads")
    void rejectsInvalidPayloadBeforeTouchingTheInbox(String caseName, AccountsValidatedEvent payload) {
        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload))
                .expectErrorSatisfies(error -> assertThat(error).isInstanceOf(IllegalArgumentException.class))
                .verify();

        verifyNoInteractions(inboxMessageProcessor, reservationRepository, walletRepository, walletEventStore, walletOutboxService);
    }

    @Test
    void rejectsPayloadWithTooManyDecimalPlacesWithPrecisionMessage() {
        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("1.123456789", "EUR")))
                .expectErrorMessage("Transfer amount exceeds the supported precision")
                .verify();
    }

    @Test
    void recordsNotSettledWhenSourceAndTargetAccountsAreTheSame() {
        when(reservationRepository.findByPaymentId(transferId)).thenReturn(Mono.empty());
        AccountsValidatedEvent samePayload = new AccountsValidatedEvent(
                transferId, sourceAccountId, sourceAccountId, new BigDecimal("25.50"), "EUR");

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, samePayload)).verifyComplete();

        verifyNotSettled("SOURCE_AND_TARGET_ACCOUNTS_MUST_DIFFER");
        verifyNoInteractions(walletRepository, walletEventStore);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("walletLookupFailures")
    void recordsNotSettledWhenWalletsCannotBeResolved(
            String caseName, WalletSetup walletSetup, String expectedReason) {
        when(reservationRepository.findByPaymentId(transferId)).thenReturn(Mono.empty());
        when(walletRepository.findByTransferAccounts(sourceAccountId, targetAccountId))
                .thenReturn(Flux.fromIterable(walletSetup.wallets(sourceAccountId, targetAccountId)));

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR"))).verifyComplete();

        verifyNotSettled(expectedReason);
        verifyNoInteractions(walletEventStore);
        verify(reservationRepository, never()).complete(any(), any(), any());
    }

    @Test
    void recordsInsufficientFundsWhenSourceBalanceIsLessThanTheAmount() {
        stubWallets(wallet(sourceAccountId, "25.49", "EUR"), wallet(targetAccountId, "0", "EUR"));

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR"))).verifyComplete();

        verifyNotSettled("INSUFFICIENT_FUNDS");
        verifyNoInteractions(walletEventStore);
        verify(reservationRepository, never()).complete(any(), any(), any());
    }

    @Test
    void settlesTransferWhenSourceBalanceEqualsTheAmount() {
        Wallet source = wallet(sourceAccountId, "25.50", "EUR");
        Wallet target = wallet(targetAccountId, "0", "EUR");
        stubWallets(source, target);
        stubSuccessfulPosting();

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR"))).verifyComplete();

        verifySettled(source, target, new BigDecimal("25.50"));
    }

    @Test
    void debitsSourceCreditsTargetAndRecordsSettledOutcome() {
        Wallet source = wallet(sourceAccountId, "100", "EUR");
        Wallet target = wallet(targetAccountId, "5", "EUR");
        stubWallets(source, target);
        stubSuccessfulPosting();

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR"))).verifyComplete();

        verifySettled(source, target, new BigDecimal("25.50"));
        verify(walletOutboxService, never()).save(any(UUID.class), eq(WalletEventType.WALLET_TRANSFER_NOT_SETTLED), any(), any(Instant.class));
    }

    @Test
    void matchesWalletCurrencyIgnoringTheCaseOfThePayloadCurrency() {
        Wallet source = wallet(sourceAccountId, "100", "EUR");
        Wallet target = wallet(targetAccountId, "5", "EUR");
        stubWallets(source, target);
        stubSuccessfulPosting();

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "eur"))).verifyComplete();

        verifySettled(source, target, new BigDecimal("25.50"));
    }

    @Test
    void picksTheWalletInThePayloadCurrencyWhenAnAccountHasSeveralWallets() {
        Wallet sourceUsd = wallet(sourceAccountId, "1000", "USD");
        Wallet source = wallet(sourceAccountId, "100", "EUR");
        Wallet target = wallet(targetAccountId, "5", "EUR");
        stubWallets(sourceUsd, source, target);
        stubSuccessfulPosting();

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR"))).verifyComplete();

        verifySettled(source, target, new BigDecimal("25.50"));
    }

    @Test
    void propagatesFailureWhenTheTargetWalletCannotBeCredited() {
        Wallet source = wallet(sourceAccountId, "100", "EUR");
        Wallet target = wallet(targetAccountId, "5", "EUR");
        stubWallets(source, target);
        when(walletEventStore.apply(eq(source), eq(WalletEventType.WALLET_DEBITED), any(), any(BigDecimal.class), any(Instant.class)))
                .thenReturn(Mono.empty());
        when(reservationRepository.insertActive(any(UUID.class), any(UUID.class), eq(transferId), any(BigDecimal.class), any(Instant.class)))
                .thenReturn(Mono.just(1));
        when(walletEventStore.apply(eq(target), eq(WalletEventType.WALLET_CREDITED), any(), any(BigDecimal.class), any(Instant.class)))
                .thenReturn(Mono.error(new IllegalStateException("credit failed")));
        when(reservationRepository.complete(eq(transferId), eq(ReservationStatus.CAPTURED), any(Instant.class)))
                .thenReturn(Mono.just(1));

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR")))
                .expectErrorMessage("credit failed")
                .verify();

    }

    @Test
    void failsWhenTheReservationIsNoLongerActiveAfterCrediting() {
        Wallet source = wallet(sourceAccountId, "100", "EUR");
        Wallet target = wallet(targetAccountId, "5", "EUR");
        stubWallets(source, target);
        stubSuccessfulPosting(Mono.just(0));

        StepVerifier.create(walletService.processAccountsValidated(EVENT_ID, payload("25.50", "EUR")))
                .expectErrorMessage("Reservation was not active for payment " + transferId)
                .verify();
    }

    static Stream<Arguments> invalidPayloads() {
        UUID id = UUID.randomUUID();
        UUID source = UUID.randomUUID();
        UUID target = UUID.randomUUID();
        BigDecimal amount = new BigDecimal("10");
        return Stream.of(
                Arguments.of("null payload", null),
                Arguments.of("missing transfer id", new AccountsValidatedEvent(null, source, target, amount, "EUR")),
                Arguments.of("missing source account", new AccountsValidatedEvent(id, null, target, amount, "EUR")),
                Arguments.of("missing target account", new AccountsValidatedEvent(id, source, null, amount, "EUR")),
                Arguments.of("missing amount", new AccountsValidatedEvent(id, source, target, null, "EUR")),
                Arguments.of("zero amount", new AccountsValidatedEvent(id, source, target, BigDecimal.ZERO, "EUR")),
                Arguments.of("negative amount", new AccountsValidatedEvent(id, source, target, new BigDecimal("-1"), "EUR")),
                Arguments.of("missing currency", new AccountsValidatedEvent(id, source, target, amount, null)),
                Arguments.of("two-letter currency", new AccountsValidatedEvent(id, source, target, amount, "EU")),
                Arguments.of("four-letter currency", new AccountsValidatedEvent(id, source, target, amount, "EURO")),
                Arguments.of("currency with digits", new AccountsValidatedEvent(id, source, target, amount, "E1R")),
                Arguments.of("too many integer digits", new AccountsValidatedEvent(id, source, target, new BigDecimal("123456789012"), "EUR")));
    }

    static Stream<Arguments> walletLookupFailures() {
        return Stream.of(
                Arguments.of("no wallets for either account", (WalletSetup) (source, target) -> java.util.List.of(),
                        "SOURCE_WALLET_NOT_FOUND"),
                Arguments.of("only the target has a wallet",
                        (WalletSetup) (source, target) -> java.util.List.of(wallet(target, "10", "EUR")),
                        "SOURCE_WALLET_NOT_FOUND"),
                Arguments.of("only the source has a wallet",
                        (WalletSetup) (source, target) -> java.util.List.of(wallet(source, "100", "EUR")),
                        "TARGET_WALLET_NOT_FOUND"),
                Arguments.of("source wallet is in another currency",
                        (WalletSetup) (source, target) -> java.util.List.of(wallet(source, "100", "USD"), wallet(target, "10", "EUR")),
                        "SOURCE_WALLET_CURRENCY_MISMATCH"),
                Arguments.of("target wallet is in another currency",
                        (WalletSetup) (source, target) -> java.util.List.of(wallet(source, "100", "EUR"), wallet(target, "10", "USD")),
                        "TARGET_WALLET_CURRENCY_MISMATCH"));
    }

    @FunctionalInterface
    interface WalletSetup {
        java.util.List<Wallet> wallets(UUID sourceAccountId, UUID targetAccountId);
    }

    private AccountsValidatedEvent payload(String amount, String currency) {
        return new AccountsValidatedEvent(transferId, sourceAccountId, targetAccountId, new BigDecimal(amount), currency);
    }

    private static Wallet wallet(UUID accountId, String balance, String currency) {
        return Wallet.builder()
                .id(UUID.randomUUID())
                .accountId(accountId)
                .balance(new BigDecimal(balance))
                .currency(currency)
                .version(0L)
                .build();
    }

    private Reservation reservation(UUID walletId) {
        return Reservation.builder()
                .id(UUID.randomUUID())
                .walletId(walletId)
                .paymentId(transferId)
                .amount(new BigDecimal("25.50"))
                .status(ReservationStatus.CAPTURED)
                .build();
    }

    private void stubWallets(Wallet... wallets) {
        when(reservationRepository.findByPaymentId(transferId)).thenReturn(Mono.empty());
        when(walletRepository.findByTransferAccounts(sourceAccountId, targetAccountId)).thenReturn(Flux.just(wallets));
    }

    private void stubSuccessfulPosting() {
        stubSuccessfulPosting(Mono.just(1));
    }

    private void stubSuccessfulPosting(Mono<Integer> completeResult) {
        when(walletEventStore.apply(any(Wallet.class), any(WalletEventType.class), any(), any(BigDecimal.class), any(Instant.class)))
                .thenReturn(Mono.empty());
        when(reservationRepository.insertActive(any(UUID.class), any(UUID.class), eq(transferId), any(BigDecimal.class), any(Instant.class)))
                .thenReturn(Mono.just(1));
        when(reservationRepository.complete(eq(transferId), eq(ReservationStatus.CAPTURED), any(Instant.class)))
                .thenReturn(completeResult);
    }

    private void verifyNotSettled(String reason) {
        ArgumentCaptor<Object> payload = ArgumentCaptor.forClass(Object.class);
        verify(walletOutboxService).save(eq(transferId), eq(WalletEventType.WALLET_TRANSFER_NOT_SETTLED), payload.capture(), any(Instant.class));
        assertThat(payload.getValue()).isEqualTo(new WalletTransferOutcomeEvent(transferId, "NOT_SETTLED", reason));
        verify(walletOutboxService, never()).save(any(UUID.class), eq(WalletEventType.WALLET_TRANSFER_SETTLED), any(), any(Instant.class));
    }

    private void verifySettled(Wallet source, Wallet target, BigDecimal amount) {
        String currency = "EUR";

        ArgumentCaptor<Object> debit = ArgumentCaptor.forClass(Object.class);
        verify(walletEventStore).apply(eq(source), eq(WalletEventType.WALLET_DEBITED), debit.capture(), eq(amount.negate()), any(Instant.class));
        assertThat(debit.getValue()).isEqualTo(new WalletDomainEvent(
                transferId, source.getId(), source.getAccountId(), target.getAccountId(), amount, currency));

        ArgumentCaptor<Object> credit = ArgumentCaptor.forClass(Object.class);
        verify(walletEventStore).apply(eq(target), eq(WalletEventType.WALLET_CREDITED), credit.capture(), eq(amount), any(Instant.class));
        assertThat(credit.getValue()).isEqualTo(new WalletDomainEvent(
                transferId, target.getId(), target.getAccountId(), source.getAccountId(), amount, currency));

        verify(reservationRepository).insertActive(any(UUID.class), eq(source.getId()), eq(transferId), eq(amount), any(Instant.class));
        verify(reservationRepository).complete(eq(transferId), eq(ReservationStatus.CAPTURED), any(Instant.class));

        ArgumentCaptor<Object> debited = ArgumentCaptor.forClass(Object.class);
        verify(walletOutboxService).save(eq(transferId), eq(WalletEventType.WALLET_DEBITED), debited.capture(), any(Instant.class));
        assertThat(debited.getValue()).usingRecursiveComparison().ignoringFields("occurredAt").isEqualTo(movement(source, target, amount, amount.negate()));

        ArgumentCaptor<Object> credited = ArgumentCaptor.forClass(Object.class);
        verify(walletOutboxService).save(eq(transferId), eq(WalletEventType.WALLET_CREDITED), credited.capture(), any(Instant.class));
        assertThat(credited.getValue()).usingRecursiveComparison().ignoringFields("occurredAt").isEqualTo(movement(target, source, amount, amount));

        ArgumentCaptor<Object> settled = ArgumentCaptor.forClass(Object.class);
        verify(walletOutboxService).save(eq(transferId), eq(WalletEventType.WALLET_TRANSFER_SETTLED), settled.capture(), any(Instant.class));
        assertThat(settled.getValue()).isEqualTo(new WalletTransferOutcomeEvent(transferId, "COMPLETED", null));
    }

    private WalletMovementEvent movement(Wallet wallet, Wallet counterparty, BigDecimal amount, BigDecimal balanceDelta) {
        return new WalletMovementEvent(
                transferId,
                null,
                wallet.getId(),
                wallet.getAccountId(),
                counterparty.getAccountId(),
                amount,
                "EUR",
                wallet.getVersion() + 1,
                wallet.getBalance().add(balanceDelta),
                null);
    }
}
