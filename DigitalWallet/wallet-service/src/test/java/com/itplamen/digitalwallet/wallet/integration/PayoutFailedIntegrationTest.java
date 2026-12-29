package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.entity.WalletEvent;
import com.itplamen.digitalwallet.wallet.event.PayoutFailedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.service.FundsReleaseService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;

class PayoutFailedIntegrationTest extends AbstractReservedFundsIntegrationTest {

    private static final String INBOX_CONSUMER = "wallet-payout-failed";

    @Autowired
    private FundsReleaseService fundsReleaseService;

    @Test
    void returnsTheReservedFundsAndPublishesFundsReleased() {
        publishPaymentEvent("PayoutFailed");

        ConsumerRecord<String, String> published = awaitPublished(paymentId, WalletEventType.FUNDS_RELEASED);
        OutboxMessage message = awaitOutboxMessage(paymentId, WalletEventType.FUNDS_RELEASED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published.value());
        assertThat(payload.get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(payload.get("walletId").asString()).isEqualTo(wallet.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(accountId.toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("100");
        assertThat(walletEvents(wallet)).extracting(WalletEvent::getEventType).containsExactly(
                WalletEventType.FUNDS_RESERVED.getEventType(),
                WalletEventType.FUNDS_RELEASED.getEventType());
        assertThat(reservationFor(paymentId).getStatus()).isEqualTo(ReservationStatus.RELEASED);
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void releasesOnlyOnceWhenTheEventIsRedelivered() {
        publishPaymentEvent("PayoutFailed");
        awaitOutboxMessage(paymentId, WalletEventType.FUNDS_RELEASED);

        publishPaymentEvent("PayoutFailed");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(wallet).getBalance()).isEqualByComparingTo("100");
            assertThat(walletEvents(wallet)).hasSize(2);
            assertThat(outboxMessagesFor(paymentId, WalletEventType.FUNDS_RELEASED)).hasSize(1);
            assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void rollsBackTheReleaseWhenTheOutboxWriteFails() {
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(walletOutboxService).save(any(), eq(WalletEventType.FUNDS_RELEASED), any(), any());

        assertThatThrownBy(() -> fundsReleaseService
                .releaseFunds(eventId, new PayoutFailedEvent(paymentId))
                .block(TIMEOUT))
                .hasMessage("outbox failed");

        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("74.50");
        assertThat(walletEvents(wallet)).hasSize(1);
        assertThat(reload(wallet).getVersion()).isEqualTo(wallet.getVersion() + 1);
        assertThat(reservationFor(paymentId).getStatus()).isEqualTo(ReservationStatus.ACTIVE);
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).isEmpty();
    }

}
