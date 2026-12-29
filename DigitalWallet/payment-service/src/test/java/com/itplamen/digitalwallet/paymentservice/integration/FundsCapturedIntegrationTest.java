package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.event.FundsCapturedEvent;
import com.itplamen.digitalwallet.paymentservice.service.FundsCapturedConsumerService;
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

class FundsCapturedIntegrationTest extends AbstractWithdrawalSagaIntegrationTest {

    private static final String WITHDRAWAL_COMPLETED = "WithdrawalCompleted";
    private static final String INBOX_CONSUMER = "payment-funds-captured";

    @Autowired
    private FundsCapturedConsumerService fundsCapturedConsumerService;
    @MockitoSpyBean
    private PaymentEventOutboxService paymentEventOutboxService;

    private final UUID eventId = UUID.randomUUID();

    @Test
    void completesThePaymentAndPublishesWithdrawalCompleted() {
        publishWalletEvent("FundsCaptured", eventId);

        ConsumerRecord<String, String> published = awaitPaymentEvent(WITHDRAWAL_COMPLETED);
        OutboxMessage message = awaitPublishedOutboxMessage(WITHDRAWAL_COMPLETED);
        assertThat(header(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published);
        assertThat(payload.get("paymentId").asString()).isEqualTo(payment.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(payment.getAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(inboxMessages(eventId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void completesAWithdrawalFromThePayoutWebhookToWithdrawalCompleted() {
        postPayoutSucceeded(UUID.randomUUID());
        awaitPaymentEvent("PayoutSucceeded");

        publishWalletEvent("FundsCaptured", eventId);

        awaitPaymentEvent(WITHDRAWAL_COMPLETED);
        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(outboxMessages()).extracting(OutboxMessage::getEventType)
                .containsExactlyInAnyOrder("PayoutSucceeded", WITHDRAWAL_COMPLETED);
    }

    @Test
    void completesThePaymentOnlyOnceWhenTheEventIsRedelivered() {
        publishWalletEvent("FundsCaptured", eventId);
        awaitPublishedOutboxMessage(WITHDRAWAL_COMPLETED);

        publishWalletEvent("FundsCaptured", eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessages()).hasSize(1);
            assertThat(inboxMessages(eventId, INBOX_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void rollsBackTheCompletionWhenTheOutboxWriteFails() {
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(paymentEventOutboxService).saveWithdrawalCompleted(any());

        assertThatThrownBy(() -> fundsCapturedConsumerService
                .handle(eventId, new FundsCapturedEvent(payment.getId()))
                .block(TIMEOUT))
                .hasMessage("outbox failed");

        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.FUNDS_RESERVED);
        assertThat(outboxMessages()).isEmpty();
        assertThat(inboxMessages(eventId, INBOX_CONSUMER)).isEmpty();
    }
}
