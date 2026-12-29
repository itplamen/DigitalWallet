package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PayoutFailedIntegrationTest extends AbstractWithdrawalSagaIntegrationTest {

    private static final String PAYOUT_FAILED = "PayoutFailed";
    private static final String REASON = "AMOUNT_LIMIT_EXCEEDED";
    private static final String INBOX_CONSUMER = "payment-payout-failed-webhook";

    private final UUID payoutId = UUID.randomUUID();

    @Test
    void publishesPayoutFailedToPaymentEvents() {
        postPayoutFailed(payoutId, REASON);

        ConsumerRecord<String, String> published = awaitPaymentEvent(PAYOUT_FAILED);
        OutboxMessage message = awaitPublishedOutboxMessage(PAYOUT_FAILED);
        assertThat(header(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published);
        assertThat(payload.get("paymentId").asString()).isEqualTo(payment.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(payment.getAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(payload.get("reason").asString()).isEqualTo(REASON);
        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.FUNDS_RESERVED);
        assertThat(reload().getReason()).isEqualTo(REASON);
        assertThat(reload().getExternalReference()).isEqualTo(payoutId.toString());
        assertThat(inboxMessages(payoutId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void emitsPayoutFailedOnlyOnceWhenTheWebhookIsRepeated() {
        postPayoutFailed(payoutId, REASON);

        postPayoutFailed(payoutId, REASON);

        assertThat(outboxMessages()).hasSize(1);
        assertThat(inboxMessages(payoutId, INBOX_CONSUMER)).hasSize(1);
    }
}
