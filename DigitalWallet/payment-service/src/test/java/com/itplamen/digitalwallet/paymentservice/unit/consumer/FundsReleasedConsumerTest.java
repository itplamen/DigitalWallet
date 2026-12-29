package com.itplamen.digitalwallet.paymentservice.unit.consumer;

import com.itplamen.digitalwallet.paymentservice.consumer.FundsReleasedConsumer;
import com.itplamen.digitalwallet.paymentservice.event.FundsReleasedEvent;
import com.itplamen.digitalwallet.paymentservice.service.FundsReleasedConsumerService;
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
class FundsReleasedConsumerTest {

    @Mock
    private FundsReleasedConsumerService fundsReleasedConsumerService;

    private FundsReleasedConsumer consumer;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new FundsReleasedConsumer(fundsReleasedConsumerService);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void readsTheWalletPayloadAndHandsThePaymentIdToTheService() {
        UUID paymentId = UUID.randomUUID();
        String payload = """
                {"paymentId":"%s","walletId":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, UUID.randomUUID(), UUID.randomUUID());
        FundsReleasedEvent expected = new FundsReleasedEvent(paymentId);
        when(fundsReleasedConsumerService.handle(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record("FundsReleased", payload))).verifyComplete();

        verify(fundsReleasedConsumerService).handle(eventId, expected);
    }

    @Test
    void ignoresOtherWalletEvents() {
        StepVerifier.create(consumer.consume(record("FundsCaptured", "{}"))).verifyComplete();

        verifyNoInteractions(fundsReleasedConsumerService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("wallet-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
