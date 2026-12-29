package com.itplamen.digitalwallet.account.unit.consumer;

import com.itplamen.digitalwallet.account.consumer.WithdrawalRequestedConsumer;
import com.itplamen.digitalwallet.account.event.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.account.service.WithdrawalRequestConsumerService;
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
class WithdrawalRequestedConsumerTest {

    private static final String WITHDRAWAL_REQUESTED = "WithdrawalRequested";

    @Mock
    private WithdrawalRequestConsumerService withdrawalRequestConsumerService;

    private WithdrawalRequestedConsumer consumer;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new WithdrawalRequestedConsumer(withdrawalRequestConsumerService);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void handsWithdrawalRequestedEventWithItsEventIdToTheService() {
        UUID paymentId = UUID.randomUUID();
        UUID accountId = UUID.randomUUID();
        String payload = """
                {"id":"%s","accountId":"%s","type":"WITHDRAWAL","amount":25.50,"currency":"EUR",
                 "status":"PENDING","createdAt":"2026-12-29T10:00:00Z","version":0}
                """.formatted(paymentId, accountId);
        WithdrawalRequestedEvent expected =
                new WithdrawalRequestedEvent(paymentId, accountId, new BigDecimal("25.50"), "EUR");
        when(withdrawalRequestConsumerService.handle(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record(WITHDRAWAL_REQUESTED, payload))).verifyComplete();

        verify(withdrawalRequestConsumerService).handle(eventId, expected);
    }

    @Test
    void ignoresOtherPaymentEvents() {
        StepVerifier.create(consumer.consume(record("DepositRequested", "{}"))).verifyComplete();

        verifyNoInteractions(withdrawalRequestConsumerService);
    }

    @Test
    void failsWhenPayloadHasNoPaymentId() {
        StepVerifier.create(consumer.consume(record(WITHDRAWAL_REQUESTED, "{\"currency\":\"EUR\"}")))
                .expectErrorMessage(WITHDRAWAL_REQUESTED + " payload has no ID")
                .verify();

        verifyNoInteractions(withdrawalRequestConsumerService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("payment-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
