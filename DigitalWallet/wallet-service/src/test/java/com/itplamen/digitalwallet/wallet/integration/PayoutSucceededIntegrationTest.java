package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.entity.WalletEvent;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.event.PayoutSucceededEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.service.FundsCaptureService;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import com.itplamen.digitalwallet.wallet.service.WithdrawalReservationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;

class PayoutSucceededIntegrationTest extends AbstractWalletKafkaIntegrationTest {

    private static final String INBOX_CONSUMER = "wallet-payout-succeeded";

    @Autowired
    private WithdrawalReservationService withdrawalReservationService;
    @Autowired
    private FundsCaptureService fundsCaptureService;
    @MockitoSpyBean
    private WalletOutboxService walletOutboxService;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();
    private Wallet wallet;

    @BeforeEach
    void reserveFundsForTheWithdrawal() {
        wallet = createWallet(accountId, "EUR", "100");
        withdrawalReservationService.reserveFunds(
                        UUID.randomUUID(),
                        new PaymentAccountValidatedEvent(accountId, new BigDecimal("25.50"), "EUR", paymentId))
                .block(TIMEOUT);
    }

    @Test
    void capturesTheReservedFundsAndPublishesFundsCaptured() {
        publishPayoutSucceeded();

        ConsumerRecord<String, String> published = awaitPublished(paymentId, WalletEventType.FUNDS_CAPTURED);
        OutboxMessage message = awaitOutboxMessage(paymentId, WalletEventType.FUNDS_CAPTURED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published.value());
        assertThat(payload.get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(payload.get("walletId").asString()).isEqualTo(wallet.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(accountId.toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("74.50");
        assertThat(walletEvents(wallet)).extracting(WalletEvent::getEventType).containsExactly(
                WalletEventType.FUNDS_RESERVED.getEventType(),
                WalletEventType.FUNDS_CAPTURED.getEventType());
        assertThat(reservationFor(paymentId).getStatus()).isEqualTo(ReservationStatus.CAPTURED);
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void capturesOnlyOnceWhenTheEventIsRedelivered() {
        publishPayoutSucceeded();
        awaitOutboxMessage(paymentId, WalletEventType.FUNDS_CAPTURED);

        publishPayoutSucceeded();

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(walletEvents(wallet)).hasSize(2);
            assertThat(outboxMessagesFor(paymentId, WalletEventType.FUNDS_CAPTURED)).hasSize(1);
            assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void rollsBackTheCaptureWhenTheOutboxWriteFails() {
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(walletOutboxService).save(any(), eq(WalletEventType.FUNDS_CAPTURED), any(), any());

        assertThatThrownBy(() -> fundsCaptureService
                .captureFunds(eventId, new PayoutSucceededEvent(paymentId))
                .block(TIMEOUT))
                .hasMessage("outbox failed");

        assertThat(walletEvents(wallet)).hasSize(1);
        assertThat(reload(wallet).getVersion()).isEqualTo(wallet.getVersion() + 1);
        assertThat(reservationFor(paymentId).getStatus()).isEqualTo(ReservationStatus.ACTIVE);
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).isEmpty();
    }

    private void publishPayoutSucceeded() {
        publishEvent("payment-events", "PayoutSucceeded", paymentId, eventId,
                Map.of("paymentId", paymentId, "accountId", accountId, "amount", new BigDecimal("25.50"), "currency", "EUR"));
    }
}
