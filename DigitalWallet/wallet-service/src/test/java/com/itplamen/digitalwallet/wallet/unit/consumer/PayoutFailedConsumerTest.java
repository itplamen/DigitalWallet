package com.itplamen.digitalwallet.wallet.unit.consumer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.wallet.consumer.PayoutFailedConsumer;
import com.itplamen.digitalwallet.wallet.event.PayoutFailedEvent;
import com.itplamen.digitalwallet.wallet.service.FundsReleaseService;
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
class PayoutFailedConsumerTest {

    @Mock
    private FundsReleaseService fundsReleaseService;

    private PayoutFailedConsumer consumer;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new PayoutFailedConsumer(fundsReleaseService);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void readsThePaymentPayloadAndHandsThePaymentIdToTheService() {
        UUID paymentId = UUID.randomUUID();
        String payload = """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR","reason":"AMOUNT_LIMIT_EXCEEDED"}
                """.formatted(paymentId, UUID.randomUUID());
        PayoutFailedEvent expected = new PayoutFailedEvent(paymentId);
        when(fundsReleaseService.releaseFunds(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record("PayoutFailed", payload))).verifyComplete();

        verify(fundsReleaseService).releaseFunds(eventId, expected);
    }

    @Test
    void ignoresOtherPaymentEvents() {
        StepVerifier.create(consumer.consume(record("PayoutSucceeded", "{}"))).verifyComplete();

        verifyNoInteractions(fundsReleaseService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("payment-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
