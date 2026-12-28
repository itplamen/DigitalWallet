package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.service.WalletEventStore;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

class AccountsValidatedRollbackIntegrationTest extends AbstractWalletIntegrationTest {

    @MockitoSpyBean
    private WalletEventStore walletEventStore;
    @MockitoSpyBean
    private WalletOutboxService walletOutboxService;

    private final UUID eventId = UUID.randomUUID();
    private final UUID transferId = UUID.randomUUID();
    private final UUID sourceAccountId = UUID.randomUUID();
    private final UUID targetAccountId = UUID.randomUUID();

    @Test
    void rollsBackTheDebitWhenCreditingTheTargetFails() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");
        failEventStoreFor(target, "credit failed");

        assertThatThrownBy(this::process).isInstanceOf(IllegalStateException.class).hasMessage("credit failed");

        assertNothingPersisted(source, "100", target, "5");
    }

    @Test
    void rollsBackEverythingWhenDebitingTheSourceFails() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");
        failEventStoreFor(source, "debit failed");

        assertThatThrownBy(this::process).isInstanceOf(IllegalStateException.class).hasMessage("debit failed");

        assertNothingPersisted(source, "100", target, "5");
    }

    @Test
    void rollsBackBalancesEventsReservationAndOutboxWhenTheLastOutboxMessageFails() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");
        failOutboxFor(WalletEventType.WALLET_TRANSFER_SETTLED, "outbox failed");

        assertThatThrownBy(this::process).isInstanceOf(IllegalStateException.class).hasMessage("outbox failed");

        assertNothingPersisted(source, "100", target, "5");
    }

    @Test
    void settlesOnRetryAfterARolledBackAttempt() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");
        failOutboxFor(WalletEventType.WALLET_TRANSFER_SETTLED, "outbox failed");
        assertThatThrownBy(this::process).hasMessage("outbox failed");
        Mockito.reset(walletOutboxService);

        process();

        assertThat(reload(source).getBalance()).isEqualByComparingTo("74.50");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("30.50");
        assertThat(inboxMessagesFor(eventId)).hasSize(1);
        assertThat(walletEvents(source)).hasSize(1);
        assertThat(walletEvents(target)).hasSize(1);
        assertThat(outboxMessagesFor(transferId)).hasSize(3);
    }

    private void process() {
        walletService.processAccountsValidated(eventId, payload(transferId, sourceAccountId, targetAccountId, "25.50", "EUR")).block();
    }

    private void failEventStoreFor(Wallet failingWallet, String message) {
        doAnswer(invocation -> {
            Wallet wallet = invocation.getArgument(0);
            return wallet.getId().equals(failingWallet.getId())
                    ? Mono.error(new IllegalStateException(message))
                    : invocation.callRealMethod();
        }).when(walletEventStore).apply(any(), any(), any(), any(), any());
    }

    private void failOutboxFor(WalletEventType eventType, String message) {
        doAnswer(invocation -> eventType.equals(invocation.getArgument(1))
                ? Mono.error(new IllegalStateException(message))
                : invocation.callRealMethod())
                .when(walletOutboxService).save(any(), any(), any(), any());
    }

    private void assertNothingPersisted(Wallet source, String sourceBalance, Wallet target, String targetBalance) {
        Wallet reloadedSource = reload(source);
        Wallet reloadedTarget = reload(target);
        assertThat(reloadedSource.getBalance()).isEqualByComparingTo(sourceBalance);
        assertThat(reloadedSource.getVersion()).isEqualTo(source.getVersion());
        assertThat(reloadedTarget.getBalance()).isEqualByComparingTo(targetBalance);
        assertThat(reloadedTarget.getVersion()).isEqualTo(target.getVersion());
        assertThat(walletEvents(source)).isEmpty();
        assertThat(walletEvents(target)).isEmpty();
        assertThat(reservationFor(transferId)).isNull();
        assertThat(outboxMessagesFor(transferId)).isEmpty();
        assertThat(inboxMessagesFor(eventId)).isEmpty();
    }
}
