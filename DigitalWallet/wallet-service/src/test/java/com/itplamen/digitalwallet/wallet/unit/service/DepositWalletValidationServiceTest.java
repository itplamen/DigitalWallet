package com.itplamen.digitalwallet.wallet.unit.service;

import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.DepositWalletRejectedEvent;
import com.itplamen.digitalwallet.wallet.event.DepositWalletValidatedEvent;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import com.itplamen.digitalwallet.wallet.service.DepositWalletValidationService;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InjectMocks;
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
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DepositWalletValidationServiceTest {

    private static final String CONSUMER = "wallet-deposit-account-validated";

    @Mock
    private WalletRepository walletRepository;
    @Mock
    private WalletOutboxService walletOutboxService;
    @Mock
    private InboxMessageProcessor inboxMessageProcessor;

    @InjectMocks
    private DepositWalletValidationService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @ParameterizedTest
    @ValueSource(strings = {"EUR", "eur"})
    void storesDepositWalletValidatedForTheWalletOfTheRequestedCurrency(String currency) {
        Wallet wallet = Wallet.builder().id(UUID.randomUUID()).accountId(accountId).currency("EUR").build();
        runsOperation();
        when(walletRepository.findByAccountIdAndCurrency(accountId, "EUR")).thenReturn(Mono.just(wallet));
        expectOutbox(WalletEventType.DEPOSIT_WALLET_VALIDATED,
                new DepositWalletValidatedEvent(paymentId, wallet.getId(), accountId, new BigDecimal("25.50"), "EUR"));

        StepVerifier.create(service.validateWallet(eventId, validated(currency))).verifyComplete();
    }

    @ParameterizedTest(name = "other wallets: {0} -> {1}")
    @CsvSource({"false, WALLET_NOT_FOUND", "true, CURRENCY_MISMATCH"})
    void storesDepositWalletRejectedWhenNoWalletMatches(boolean hasOtherWallets, String reason) {
        runsOperation();
        when(walletRepository.findByAccountIdAndCurrency(accountId, "EUR")).thenReturn(Mono.empty());
        when(walletRepository.existsByAccountId(accountId)).thenReturn(Mono.just(hasOtherWallets));
        expectOutbox(WalletEventType.DEPOSIT_WALLET_REJECTED, new DepositWalletRejectedEvent(paymentId, reason));

        StepVerifier.create(service.validateWallet(eventId, validated("EUR"))).verifyComplete();
    }

    @Test
    void rejectsAnInvalidCurrencyWithoutLoadingWallets() {
        runsOperation();
        expectOutbox(WalletEventType.DEPOSIT_WALLET_REJECTED,
                new DepositWalletRejectedEvent(paymentId, "INVALID_CURRENCY"));

        StepVerifier.create(service.validateWallet(eventId, validated("EURO"))).verifyComplete();

        verifyNoInteractions(walletRepository);
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.validateWallet(eventId, validated("EUR"))).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq(CONSUMER), any());
        verifyNoInteractions(walletRepository, walletOutboxService);
    }

    @ParameterizedTest(name = "payment ID missing: {0}")
    @ValueSource(booleans = {true, false})
    void failsWithoutTouchingTheInboxWhenAnIdIsMissing(boolean paymentIdMissing) {
        PaymentAccountValidatedEvent event = new PaymentAccountValidatedEvent(
                paymentIdMissing ? accountId : null, BigDecimal.TEN, "EUR", paymentIdMissing ? null : paymentId);

        StepVerifier.create(service.validateWallet(eventId, event))
                .expectError(IllegalArgumentException.class)
                .verify();

        verifyNoInteractions(inboxMessageProcessor, walletRepository, walletOutboxService);
    }

    private void runsOperation() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private void expectOutbox(WalletEventType eventType, Object payload) {
        when(walletOutboxService.save(eq(paymentId), eq(eventType), eq(payload), any(Instant.class)))
                .thenReturn(Mono.empty());
    }

    private PaymentAccountValidatedEvent validated(String currency) {
        return new PaymentAccountValidatedEvent(accountId, new BigDecimal("25.50"), currency, paymentId);
    }
}
