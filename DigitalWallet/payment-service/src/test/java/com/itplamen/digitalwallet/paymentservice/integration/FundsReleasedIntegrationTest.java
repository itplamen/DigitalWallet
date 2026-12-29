package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.event.FundsReleasedEvent;
import com.itplamen.digitalwallet.paymentservice.service.FundsReleasedConsumerService;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;

class FundsReleasedIntegrationTest extends AbstractWithdrawalSagaIntegrationTest {

    private static final String WITHDRAWAL_FAILED = "WithdrawalFailed";
    private static final String INBOX_CONSUMER = "payment-funds-released";

    @Autowired
    private FundsReleasedConsumerService fundsReleasedConsumerService;
    @MockitoSpyBean
    private PaymentEventOutboxService paymentEventOutboxService;

    private final UUID eventId = UUID.randomUUID();

    @Test
    void failsThePaymentAndPublishesWithdrawalFailed() {
        publishWalletEvent("FundsReleased", eventId);

        ConsumerRecord<String, String> published = awaitPaymentEvent(WITHDRAWAL_FAILED);
        OutboxMessage message = awaitPublishedOutboxMessage(WITHDRAWAL_FAILED);
        assertThat(header(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published);
        assertThat(payload.get("paymentId").asString()).isEqualTo(payment.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(payment.getAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(inboxMessages(eventId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void failsAWithdrawalFromThePayoutWebhookToWithdrawalFailed() {
        postPayoutFailed(UUID.randomUUID(), "AMOUNT_LIMIT_EXCEEDED");
        awaitPaymentEvent("PayoutFailed");

        publishWalletEvent("FundsReleased", eventId);

        awaitPaymentEvent(WITHDRAWAL_FAILED);
        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(reload().getReason()).isEqualTo("AMOUNT_LIMIT_EXCEEDED");
        assertThat(json(awaitPaymentEvent(WITHDRAWAL_FAILED)).get("reason").asString()).isEqualTo("AMOUNT_LIMIT_EXCEEDED");
        assertThat(outboxMessages()).extracting(OutboxMessage::getEventType)
                .containsExactlyInAnyOrder("PayoutFailed", WITHDRAWAL_FAILED);
    }

    @Test
    void failsThePaymentOnlyOnceWhenTheEventIsRedelivered() {
        publishWalletEvent("FundsReleased", eventId);
        awaitPublishedOutboxMessage(WITHDRAWAL_FAILED);

        publishWalletEvent("FundsReleased", eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessages()).hasSize(1);
            assertThat(inboxMessages(eventId, INBOX_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void rollsBackTheFailureWhenTheOutboxWriteFails() {
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(paymentEventOutboxService).saveWithdrawalFailed(any());

        assertThatThrownBy(() -> fundsReleasedConsumerService
                .handle(eventId, new FundsReleasedEvent(payment.getId()))
                .block(TIMEOUT))
                .hasMessage("outbox failed");

        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.FUNDS_RESERVED);
        assertThat(outboxMessages()).isEmpty();
        assertThat(inboxMessages(eventId, INBOX_CONSUMER)).isEmpty();
    }
}
