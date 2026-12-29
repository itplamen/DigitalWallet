package com.itplamen.digitalwallet.wallet.unit.consumer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.wallet.consumer.PayoutSucceededConsumer;
import com.itplamen.digitalwallet.wallet.event.PayoutSucceededEvent;
import com.itplamen.digitalwallet.wallet.service.FundsCaptureService;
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
class PayoutSucceededConsumerTest {

    @Mock
    private FundsCaptureService fundsCaptureService;

    private PayoutSucceededConsumer consumer;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new PayoutSucceededConsumer(fundsCaptureService);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void readsThePaymentPayloadAndHandsThePaymentIdToTheService() {
        UUID paymentId = UUID.randomUUID();
        String payload = """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, UUID.randomUUID());
        PayoutSucceededEvent expected = new PayoutSucceededEvent(paymentId);
        when(fundsCaptureService.captureFunds(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record("PayoutSucceeded", payload))).verifyComplete();

        verify(fundsCaptureService).captureFunds(eventId, expected);
    }

    @Test
    void ignoresOtherPaymentEvents() {
        StepVerifier.create(consumer.consume(record("PayoutFailed", "{}"))).verifyComplete();

        verifyNoInteractions(fundsCaptureService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("payment-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
