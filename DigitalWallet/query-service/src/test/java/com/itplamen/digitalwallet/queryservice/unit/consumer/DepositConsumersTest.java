package com.itplamen.digitalwallet.queryservice.unit.consumer;

import com.itplamen.digitalwallet.contracts.payment.DepositCompletedEvent;
import com.itplamen.digitalwallet.contracts.payment.DepositFailedEvent;
import com.itplamen.digitalwallet.contracts.payment.DepositRequestedEvent;
import com.itplamen.digitalwallet.queryservice.consumer.DepositCompletedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.DepositFailedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.DepositRequestedConsumer;
import com.itplamen.digitalwallet.queryservice.service.DepositConsumerService;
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
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DepositConsumersTest {

    private static final BigDecimal AMOUNT = new BigDecimal("25.50");

    @Mock
    private DepositConsumerService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    private DepositRequestedConsumer requestedConsumer;
    private DepositCompletedConsumer completedConsumer;
    private DepositFailedConsumer failedConsumer;

    @BeforeEach
    void setUp() {
        JsonMapper jsonMapper = JsonMapper.builder().build();
        requestedConsumer = new DepositRequestedConsumer(service);
        requestedConsumer.setObjectMapper(jsonMapper);
        completedConsumer = new DepositCompletedConsumer(service);
        completedConsumer.setObjectMapper(jsonMapper);
        failedConsumer = new DepositFailedConsumer(service);
        failedConsumer.setObjectMapper(jsonMapper);
    }

    @Test
    void handlesDepositRequested() {
        DepositRequestedEvent expected = new DepositRequestedEvent(paymentId, accountId, AMOUNT, "EUR");
        when(service.handleRequested(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(requestedConsumer.consume(record("DepositRequested", """
                {"id":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, accountId)))).verifyComplete();

        verify(service).handleRequested(eventId, expected);
    }

    @Test
    void handlesDepositCompleted() {
        DepositCompletedEvent expected = new DepositCompletedEvent(paymentId, accountId, AMOUNT, "EUR");
        when(service.handleCompleted(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(completedConsumer.consume(record("DepositCompleted", """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, accountId)))).verifyComplete();

        verify(service).handleCompleted(eventId, expected);
    }

    @Test
    void handlesDepositFailedWithItsReason() {
        DepositFailedEvent expected = new DepositFailedEvent(paymentId, accountId, AMOUNT, "EUR", "AMOUNT_LIMIT_EXCEEDED");
        when(service.handleFailed(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(failedConsumer.consume(record("DepositFailed", """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR","reason":"AMOUNT_LIMIT_EXCEEDED"}
                """.formatted(paymentId, accountId)))).verifyComplete();

        verify(service).handleFailed(eventId, expected);
    }

    @Test
    void ignoresOtherPaymentEventTypes() {
        StepVerifier.create(requestedConsumer.consume(record("WithdrawalRequested", "{}"))).verifyComplete();
        StepVerifier.create(completedConsumer.consume(record("WithdrawalCompleted", "{}"))).verifyComplete();
        StepVerifier.create(failedConsumer.consume(record("DepositConfirmed", "{}"))).verifyComplete();

        verifyNoInteractions(service);
    }

    @Test
    void rejectsAnEventWithoutAPaymentId() {
        StepVerifier.create(requestedConsumer.consume(record("DepositRequested", "{}")))
                .expectError(IllegalArgumentException.class).verify();
        StepVerifier.create(completedConsumer.consume(record("DepositCompleted", "{}")))
                .expectError(IllegalArgumentException.class).verify();
        StepVerifier.create(failedConsumer.consume(record("DepositFailed", "{}")))
                .expectError(IllegalArgumentException.class).verify();

        verifyNoInteractions(service);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        return ConsumerRecords.record("payment-events", eventType, eventId, payload);
    }
}
