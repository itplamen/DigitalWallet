package com.itplamen.digitalwallet.account.unit.consumer;

import com.itplamen.digitalwallet.account.consumer.DepositRequestedConsumer;
import com.itplamen.digitalwallet.contracts.payment.DepositRequestedEvent;
import com.itplamen.digitalwallet.account.service.DepositRequestConsumerService;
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

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DepositRequestedConsumerTest {

    private static final String DEPOSIT_REQUESTED = "DepositRequested";

    @Mock
    private DepositRequestConsumerService depositRequestConsumerService;

    private DepositRequestedConsumer consumer;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new DepositRequestedConsumer(depositRequestConsumerService);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void handsDepositRequestedEventWithItsEventIdToTheService() {
        UUID paymentId = UUID.randomUUID();
        UUID accountId = UUID.randomUUID();
        String payload = """
                {"id":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, accountId);
        DepositRequestedEvent expected =
                new DepositRequestedEvent(paymentId, accountId, new BigDecimal("25.50"), "EUR");
        when(depositRequestConsumerService.handle(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record(DEPOSIT_REQUESTED, payload))).verifyComplete();

        verify(depositRequestConsumerService).handle(eventId, expected);
    }

    @Test
    void ignoresOtherPaymentEvents() {
        StepVerifier.create(consumer.consume(record("WithdrawalRequested", "{}"))).verifyComplete();

        verifyNoInteractions(depositRequestConsumerService);
    }

    @Test
    void failsWhenPayloadHasNoPaymentId() {
        StepVerifier.create(consumer.consume(record(DEPOSIT_REQUESTED, "{\"currency\":\"EUR\"}")))
                .expectErrorMessage(DEPOSIT_REQUESTED + " payload has no ID")
                .verify();

        verifyNoInteractions(depositRequestConsumerService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("payment-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
