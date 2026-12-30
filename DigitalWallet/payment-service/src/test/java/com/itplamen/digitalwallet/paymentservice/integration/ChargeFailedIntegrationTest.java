package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.dto.ChargeFailedWebhookRequest;
import com.itplamen.digitalwallet.paymentservice.service.ChargeWebhookService;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;

class ChargeFailedIntegrationTest extends AbstractPaymentSagaIntegrationTest {

    private static final String INBOX_CONSUMER = "payment-charge-failed-webhook";

    private static final String REASON = "AMOUNT_LIMIT_EXCEEDED";

    @Autowired
    private ChargeWebhookService chargeWebhookService;
    @MockitoSpyBean
    private PaymentEventOutboxService paymentEventOutboxService;

    private final UUID chargeId = UUID.randomUUID();

    @Override
    protected PaymentType paymentType() {
        return PaymentType.DEPOSIT;
    }

    @Override
    protected PaymentStatus initialStatus() {
        return PaymentStatus.WALLET_VALIDATED;
    }

    @Test
    void marksThePaymentFailedAndPublishesDepositFailed() {
        postChargeFailed(chargeId, REASON);

        ConsumerRecord<String, String> published = awaitPaymentEvent("DepositFailed");
        OutboxMessage message = awaitPublishedOutboxMessage("DepositFailed");
        assertThat(header(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        assertDepositPayload(json(published));
        assertThat(json(published).get("reason").asString()).isEqualTo(REASON);
        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(reload().getReason()).isEqualTo(REASON);
        assertThat(reload().getExternalReference()).isEqualTo(chargeId.toString());
        assertThat(inboxMessages(chargeId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void emitsDepositFailedOnlyOnceWhenTheWebhookIsRepeated() {
        postChargeFailed(chargeId, REASON);

        postChargeFailed(chargeId, REASON);

        assertThat(outboxMessages()).hasSize(1);
        assertThat(inboxMessages(chargeId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void keepsTheDepositFailedWhenASuccessWebhookArrivesLater() {
        postChargeFailed(chargeId, REASON);

        postChargeSucceeded(chargeId);

        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(outboxMessages()).extracting(OutboxMessage::getEventType).containsExactly("DepositFailed");
    }

    @Test
    void rollsBackTheFailureWhenTheOutboxWriteFails() {
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(paymentEventOutboxService).saveDepositFailed(any());

        assertThatThrownBy(() -> chargeWebhookService
                .handleChargeFailed(new ChargeFailedWebhookRequest(chargeId, payment.getId(), REASON))
                .block(TIMEOUT))
                .hasMessage("outbox failed");

        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.WALLET_VALIDATED);
        assertThat(outboxMessages()).isEmpty();
        assertThat(inboxMessages(chargeId, INBOX_CONSUMER)).isEmpty();
    }

    private void assertDepositPayload(JsonNode payload) {
        assertThat(payload.get("paymentId").asString()).isEqualTo(payment.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(payment.getAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
    }
}
