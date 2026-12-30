package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;

abstract class AbstractRejectedPaymentIntegrationTest extends AbstractPaymentSagaIntegrationTest {

    @MockitoSpyBean
    private PaymentEventOutboxService paymentEventOutboxService;

    private final UUID eventId = UUID.randomUUID();

    protected String failureEventType() {
        return "WithdrawalFailed";
    }

    protected abstract String topic();

    protected abstract String rejectionEventType();

    protected abstract String inboxConsumer();

    protected abstract String sampleReason();

    protected abstract Mono<Void> handleRejection(UUID eventId, String reason);

    @Override
    protected PaymentStatus initialStatus() {
        return PaymentStatus.PENDING;
    }

    @Test
    void failsThePaymentOnlyOnceWhenTheEventIsRedelivered() {
        publishRejection(sampleReason());
        awaitPublishedOutboxMessage(failureEventType());

        publishRejection(sampleReason());

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessages()).hasSize(1);
            assertThat(inboxMessages(eventId, inboxConsumer())).hasSize(1);
        });
    }

    @Test
    void rollsBackTheFailureWhenTheOutboxWriteFails() {
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(paymentEventOutboxService).saveWithdrawalFailed(any());
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(paymentEventOutboxService).saveDepositFailed(any());

        assertThatThrownBy(() -> handleRejection(eventId, sampleReason()).block(TIMEOUT))
                .hasMessage("outbox failed");

        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.PENDING);
        assertThat(reload().getReason()).isNull();
        assertThat(outboxMessages()).isEmpty();
        assertThat(inboxMessages(eventId, inboxConsumer())).isEmpty();
    }

    protected void assertFailsThePaymentAndPublishesTheFailure(String reason) {
        publishRejection(reason);

        ConsumerRecord<String, String> published = awaitPaymentEvent(failureEventType());
        OutboxMessage message = awaitPublishedOutboxMessage(failureEventType());
        assertThat(header(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published);
        assertThat(payload.get("paymentId").asString()).isEqualTo(payment.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(payment.getAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(payload.get("reason").asString()).isEqualTo(reason);
        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(reload().getReason()).isEqualTo(reason);
        assertThat(inboxMessages(eventId, inboxConsumer())).hasSize(1);
    }

    private void publishRejection(String reason) {
        publishEvent(topic(), rejectionEventType(), eventId, Map.of("paymentId", payment.getId(), "reason", reason));
    }
}
