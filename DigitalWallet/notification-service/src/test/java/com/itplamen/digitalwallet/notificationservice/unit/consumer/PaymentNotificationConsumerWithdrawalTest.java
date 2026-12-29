package com.itplamen.digitalwallet.notificationservice.unit.consumer;

import com.itplamen.digitalwallet.notificationservice.consumer.PaymentNotificationConsumer;
import com.itplamen.digitalwallet.notificationservice.service.NotificationDeliveryService;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentNotificationConsumerWithdrawalTest {

    @Mock
    private NotificationDeliveryService notificationDeliveryService;

    private PaymentNotificationConsumer consumer;
    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new PaymentNotificationConsumer(JsonMapper.builder().build(), notificationDeliveryService);
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(nullValues = "none", value = {
            "WithdrawalCompleted, COMPLETED, none",
            "WithdrawalFailed,    FAILED,    INSUFFICIENT_FUNDS"})
    void handsTheWithdrawalOutcomeToTheDeliveryService(String eventType, String status, String reason) {
        String reasonField = reason == null ? "" : ",\"reason\":\"" + reason + "\"";
        String payload = """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR"%s}
                """.formatted(paymentId, accountId, reasonField);
        when(notificationDeliveryService.processPayment(
                eventId, "WITHDRAWAL", paymentId, accountId, status, reason, new BigDecimal("25.50"), "EUR"))
                .thenReturn(Mono.empty());

        StepVerifier.create(consumer.consumePaymentEvent(record(eventType, payload))).verifyComplete();

        verify(notificationDeliveryService).processPayment(
                eventId, "WITHDRAWAL", paymentId, accountId, status, reason, new BigDecimal("25.50"), "EUR");
    }

    @ParameterizedTest
    @ValueSource(strings = {"WithdrawalRequested", "PayoutSucceeded", "PayoutFailed"})
    void ignoresIntermediateWithdrawalEvents(String eventType) {
        StepVerifier.create(consumer.consumePaymentEvent(record(eventType, "{}"))).verifyComplete();

        verifyNoInteractions(notificationDeliveryService);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = "not json")
    void failsOnAnUnreadablePayload(String payload) {
        StepVerifier.create(consumer.consumePaymentEvent(record("WithdrawalCompleted", payload)))
                .expectError(IllegalArgumentException.class)
                .verify();

        verifyNoInteractions(notificationDeliveryService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("payment-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
