package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.entity.WalletEvent;
import com.itplamen.digitalwallet.wallet.event.DepositConfirmedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.service.DepositCreditService;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Flux;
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

class DepositConfirmedIntegrationTest extends AbstractWalletKafkaIntegrationTest {

    private static final String INBOX_CONSUMER = "wallet-deposit-confirmed";

    @Autowired
    private DepositCreditService depositCreditService;
    @MockitoSpyBean
    private WalletOutboxService walletOutboxService;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @Test
    void creditsTheWalletAndPublishesWalletCredited() {
        Wallet wallet = createWallet(accountId, "EUR", "100");
        Wallet otherCurrency = createWallet(accountId, "USD", "100");

        publishDepositConfirmed();

        ConsumerRecord<String, String> published = awaitPublished(paymentId, WalletEventType.WALLET_CREDITED);
        OutboxMessage message = awaitOutboxMessage(paymentId, WalletEventType.WALLET_CREDITED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published.value());
        assertThat(payload.get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(payload.get("walletId").asString()).isEqualTo(wallet.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(accountId.toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("balanceAfter").decimalValue()).isEqualByComparingTo("125.50");
        assertThat(payload.get("walletVersion").asLong()).isEqualTo(wallet.getVersion() + 1);
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("125.50");
        assertThat(reload(otherCurrency).getBalance()).isEqualByComparingTo("100");
        assertThat(walletEvents(wallet)).extracting(WalletEvent::getEventType)
                .containsExactly(WalletEventType.WALLET_CREDITED.getEventType());
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void creditsOnlyOnceWhenTheEventIsRedelivered() {
        Wallet wallet = createWallet(accountId, "EUR", "100");
        publishDepositConfirmed();
        awaitOutboxMessage(paymentId, WalletEventType.WALLET_CREDITED);

        publishDepositConfirmed();

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(wallet).getBalance()).isEqualByComparingTo("125.50");
            assertThat(walletEvents(wallet)).hasSize(1);
            assertThat(outboxMessagesFor(paymentId)).hasSize(1);
        });
    }

    @Test
    void keepsEveryCreditWhenDepositsToOneWalletRunConcurrently() {
        Wallet wallet = createWallet(accountId, "EUR", "100");

        Flux.range(0, 8)
                .flatMap(deposit -> depositCreditService.creditWallet(UUID.randomUUID(),
                        new DepositConfirmedEvent(UUID.randomUUID(), accountId, BigDecimal.TEN, "EUR")), 8)
                .blockLast(TIMEOUT);

        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("180");
        assertThat(walletEvents(wallet)).hasSize(8);
    }

    @Test
    void rollsBackTheCreditWhenTheOutboxWriteFails() {
        Wallet wallet = createWallet(accountId, "EUR", "100");
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(walletOutboxService).save(any(), any(), any(), any());

        assertThatThrownBy(() -> depositCreditService.creditWallet(eventId, confirmed()).block(TIMEOUT))
                .hasMessage("outbox failed");

        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("100");
        assertThat(walletEvents(wallet)).isEmpty();
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).isEmpty();
    }

    private void publishDepositConfirmed() {
        publishEvent("payment-events", "DepositConfirmed", paymentId, eventId, confirmed());
    }

    private DepositConfirmedEvent confirmed() {
        return new DepositConfirmedEvent(paymentId, accountId, new BigDecimal("25.50"), "EUR");
    }
}
