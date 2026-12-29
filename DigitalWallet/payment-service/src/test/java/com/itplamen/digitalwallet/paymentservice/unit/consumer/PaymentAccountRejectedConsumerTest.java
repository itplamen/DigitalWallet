package com.itplamen.digitalwallet.paymentservice.unit.consumer;

import com.itplamen.digitalwallet.paymentservice.consumer.PaymentAccountRejectedConsumer;
import com.itplamen.digitalwallet.paymentservice.event.PaymentAccountRejectedEvent;
import com.itplamen.digitalwallet.paymentservice.service.PaymentAccountRejectedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentAccountRejectedConsumerTest {

    @Mock
    private PaymentAccountRejectedConsumerService paymentAccountRejectedConsumerService;

    private PaymentAccountRejectedConsumer consumer;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new PaymentAccountRejectedConsumer(paymentAccountRejectedConsumerService);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void handsThePaymentIdAndReasonToTheService() {
        UUID paymentId = UUID.randomUUID();
        String payload = """
                {"paymentId":"%s","reason":"PAYMENT_LIMIT_EXCEEDED"}
                """.formatted(paymentId);
        PaymentAccountRejectedEvent expected = new PaymentAccountRejectedEvent(paymentId, "PAYMENT_LIMIT_EXCEEDED");
        when(paymentAccountRejectedConsumerService.handle(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record("PaymentAccountRejected", payload))).verifyComplete();

        verify(paymentAccountRejectedConsumerService).handle(eventId, expected);
    }

    @Test
    void ignoresOtherAccountEvents() {
        StepVerifier.create(consumer.consume(record("WithdrawalAccountValidated", "{}"))).verifyComplete();

        verifyNoInteractions(paymentAccountRejectedConsumerService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("account-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
