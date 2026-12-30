package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.event.WalletCreditedEvent;
import com.itplamen.digitalwallet.paymentservice.service.WalletCreditedConsumerService;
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

class WalletCreditedIntegrationTest extends AbstractPaymentSagaIntegrationTest {

    private static final String INBOX_CONSUMER = "payment-wallet-credited";

    @Autowired
    private WalletCreditedConsumerService walletCreditedConsumerService;
    @MockitoSpyBean
    private PaymentEventOutboxService paymentEventOutboxService;

    private final UUID eventId = UUID.randomUUID();

    @Override
    protected PaymentType paymentType() {
        return PaymentType.DEPOSIT;
    }

    @Override
    protected PaymentStatus initialStatus() {
        return PaymentStatus.CHARGED;
    }

    @Test
    void completesThePaymentAndPublishesDepositCompleted() {
        publishWalletEvent("WalletCredited", eventId);

        ConsumerRecord<String, String> published = awaitPaymentEvent("DepositCompleted");
        OutboxMessage message = awaitPublishedOutboxMessage("DepositCompleted");
        assertThat(header(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        assertDepositPayload(json(published));
        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(inboxMessages(eventId, INBOX_CONSUMER)).hasSize(1);
    }

    @Test
    void completesThePaymentOnlyOnceWhenTheEventIsRedelivered() {
        publishWalletEvent("WalletCredited", eventId);
        awaitPublishedOutboxMessage("DepositCompleted");

        publishWalletEvent("WalletCredited", eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessages()).hasSize(1);
            assertThat(inboxMessages(eventId, INBOX_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void rollsBackTheCompletionWhenTheOutboxWriteFails() {
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(paymentEventOutboxService).saveDepositCompleted(any());

        assertThatThrownBy(() -> walletCreditedConsumerService
                .handle(eventId, new WalletCreditedEvent(payment.getId()))
                .block(TIMEOUT))
                .hasMessage("outbox failed");

        assertThat(reload().getStatus()).isEqualTo(PaymentStatus.CHARGED);
        assertThat(outboxMessages()).isEmpty();
        assertThat(inboxMessages(eventId, INBOX_CONSUMER)).isEmpty();
    }

    private void assertDepositPayload(JsonNode payload) {
        assertThat(payload.get("paymentId").asString()).isEqualTo(payment.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(payment.getAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
    }
}
