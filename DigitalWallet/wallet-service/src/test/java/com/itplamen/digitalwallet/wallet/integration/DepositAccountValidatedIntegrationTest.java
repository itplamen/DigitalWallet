package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.service.DepositWalletValidationService;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;

class DepositAccountValidatedIntegrationTest extends AbstractWalletKafkaIntegrationTest {

    private static final String DEPOSIT_ACCOUNT_VALIDATED = "DepositAccountValidated";
    private static final String INBOX_CONSUMER = "wallet-deposit-account-validated";

    @Autowired
    private DepositWalletValidationService depositWalletValidationService;
    @MockitoSpyBean
    private WalletOutboxService walletOutboxService;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @Test
    void publishesDepositWalletValidatedWithoutChangingTheWallet() {
        Wallet wallet = createWallet(accountId, "EUR", "100");

        publishDepositAccountValidated();

        ConsumerRecord<String, String> published = awaitPublished(paymentId, WalletEventType.DEPOSIT_WALLET_VALIDATED);
        OutboxMessage message = awaitOutboxMessage(paymentId, WalletEventType.DEPOSIT_WALLET_VALIDATED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published.value());
        assertThat(payload.get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(payload.get("walletId").asString()).isEqualTo(wallet.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(accountId.toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        assertUnchanged(wallet);
    }

    @ParameterizedTest(name = "wallet {0} -> {1}")
    @CsvSource({"NONE, WALLET_NOT_FOUND", "USD, CURRENCY_MISMATCH"})
    void publishesDepositWalletRejectedWhenNoWalletMatches(String walletCurrency, String reason) {
        Wallet wallet = walletCurrency.equals("NONE") ? null : createWallet(accountId, walletCurrency, "100");

        publishDepositAccountValidated();

        ConsumerRecord<String, String> published = awaitPublished(paymentId, WalletEventType.DEPOSIT_WALLET_REJECTED);
        assertThat(json(published.value()).get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(json(published.value()).get("reason").asString()).isEqualTo(reason);
        assertThat(outboxMessagesFor(paymentId)).hasSize(1);
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        if (wallet != null) {
            assertUnchanged(wallet);
        }
    }

    @Test
    void validatesOnlyOnceWhenTheEventIsRedelivered() {
        createWallet(accountId, "EUR", "100");
        publishDepositAccountValidated();
        awaitOutboxMessage(paymentId, WalletEventType.DEPOSIT_WALLET_VALIDATED);

        publishDepositAccountValidated();

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessagesFor(paymentId)).hasSize(1);
            assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void rollsBackTheInboxRecordWhenTheOutboxWriteFails() {
        createWallet(accountId, "EUR", "100");
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(walletOutboxService).save(any(), any(), any(), any());

        assertThatThrownBy(() -> depositWalletValidationService.validateWallet(eventId, validated()).block())
                .hasMessage("outbox failed");

        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).isEmpty();
        assertThat(outboxMessagesFor(paymentId)).isEmpty();
    }

    private void publishDepositAccountValidated() {
        publishAccountEvent(DEPOSIT_ACCOUNT_VALIDATED, paymentId, eventId, validated());
    }

    private PaymentAccountValidatedEvent validated() {
        return new PaymentAccountValidatedEvent(accountId, new BigDecimal("25.50"), "EUR", paymentId);
    }

    private void assertUnchanged(Wallet wallet) {
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo(wallet.getBalance());
        assertThat(reload(wallet).getVersion()).isEqualTo(wallet.getVersion());
        assertThat(walletEvents(wallet)).isEmpty();
    }
}
