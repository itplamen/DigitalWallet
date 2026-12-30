package com.itplamen.digitalwallet.wallet.unit.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.DepositConfirmedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import com.itplamen.digitalwallet.wallet.service.DepositCreditService;
import com.itplamen.digitalwallet.wallet.service.WalletEventStore;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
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
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DepositCreditServiceTest {

    private static final String CONSUMER = "wallet-deposit-confirmed";

    @Mock
    private WalletRepository walletRepository;
    @Mock
    private WalletEventStore walletEventStore;
    @Mock
    private WalletOutboxService walletOutboxService;
    @Mock
    private InboxMessageProcessor inboxMessageProcessor;

    @InjectMocks
    private DepositCreditService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();
    private final BigDecimal amount = new BigDecimal("25.50");

    @Test
    void appendsWalletCreditedToTheWalletOfTheSameCurrencyAndThenPublishesIt() {
        Wallet wallet = wallet("EUR");
        runsOperation();
        when(walletRepository.findByAccountId(accountId)).thenReturn(Flux.just(wallet("USD"), wallet));
        when(walletEventStore.apply(eq(wallet), eq(WalletEventType.WALLET_CREDITED), any(), eq(amount), any()))
                .thenReturn(Mono.empty());
        when(walletOutboxService.save(eq(paymentId), eq(WalletEventType.WALLET_CREDITED), any(), any()))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.creditWallet(eventId, confirmed("eur", amount))).verifyComplete();

        ArgumentCaptor<Object> published = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Instant> publishedAt = ArgumentCaptor.forClass(Instant.class);
        InOrder inOrder = inOrder(walletEventStore, walletOutboxService);
        inOrder.verify(walletEventStore).apply(any(), any(), any(), any(), any());
        inOrder.verify(walletOutboxService).save(any(), any(), published.capture(), publishedAt.capture());
        assertThat(published.getValue()).isEqualTo(new WalletMovementEvent(
                null, paymentId, wallet.getId(), accountId, null, amount, "EUR",
                4, new BigDecimal("125.50"), publishedAt.getValue()));
    }

    @Test
    void failsForARetryWhenThereIsNoWalletInTheCurrency() {
        runsOperation();
        when(walletRepository.findByAccountId(accountId)).thenReturn(Flux.just(wallet("USD")));

        StepVerifier.create(service.creditWallet(eventId, confirmed("EUR", amount)))
                .expectError(IllegalStateException.class)
                .verify();

        verifyNoInteractions(walletEventStore, walletOutboxService);
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.creditWallet(eventId, confirmed("EUR", amount))).verifyComplete();

        verifyNoInteractions(walletRepository, walletEventStore, walletOutboxService);
    }

    @ParameterizedTest(name = "amount {0}, currency {1}")
    @CsvSource({"0, EUR", "-1, EUR", "10, EURO"})
    void rejectsInvalidCreditFieldsBeforeTouchingTheInbox(BigDecimal invalidAmount, String currency) {
        StepVerifier.create(service.creditWallet(eventId, confirmed(currency, invalidAmount)))
                .expectError(IllegalArgumentException.class)
                .verify();

        verifyNoInteractions(inboxMessageProcessor, walletRepository, walletEventStore, walletOutboxService);
    }

    private void runsOperation() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private DepositConfirmedEvent confirmed(String currency, BigDecimal value) {
        return new DepositConfirmedEvent(paymentId, accountId, value, currency);
    }

    private Wallet wallet(String currency) {
        return Wallet.builder()
                .id(UUID.randomUUID())
                .accountId(accountId)
                .currency(currency)
                .balance(new BigDecimal("100"))
                .version(3L)
                .build();
    }
}
