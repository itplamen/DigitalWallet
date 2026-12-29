package com.itplamen.digitalwallet.queryservice.unit.consumer;

import com.itplamen.digitalwallet.contracts.payment.WithdrawalCompletedEvent;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalFailedEvent;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.queryservice.consumer.WithdrawalCompletedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.WithdrawalFailedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.WithdrawalRequestedConsumer;
import com.itplamen.digitalwallet.queryservice.service.WithdrawalConsumerService;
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
class WithdrawalConsumersTest {

    private static final BigDecimal AMOUNT = new BigDecimal("25.50");

    @Mock
    private WithdrawalConsumerService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    private WithdrawalRequestedConsumer requestedConsumer;
    private WithdrawalCompletedConsumer completedConsumer;
    private WithdrawalFailedConsumer failedConsumer;

    @BeforeEach
    void setUp() {
        JsonMapper jsonMapper = JsonMapper.builder().build();
        requestedConsumer = new WithdrawalRequestedConsumer(service);
        requestedConsumer.setObjectMapper(jsonMapper);
        completedConsumer = new WithdrawalCompletedConsumer(service);
        completedConsumer.setObjectMapper(jsonMapper);
        failedConsumer = new WithdrawalFailedConsumer(service);
        failedConsumer.setObjectMapper(jsonMapper);
    }

    @Test
    void handlesWithdrawalRequested() {
        WithdrawalRequestedEvent expected = new WithdrawalRequestedEvent(paymentId, accountId, AMOUNT, "EUR");
        when(service.handleRequested(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(requestedConsumer.consume(record("WithdrawalRequested", """
                {"id":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, accountId)))).verifyComplete();

        verify(service).handleRequested(eventId, expected);
    }

    @Test
    void handlesWithdrawalCompleted() {
        WithdrawalCompletedEvent expected = new WithdrawalCompletedEvent(paymentId, accountId, AMOUNT, "EUR");
        when(service.handleCompleted(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(completedConsumer.consume(record("WithdrawalCompleted", """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, accountId)))).verifyComplete();

        verify(service).handleCompleted(eventId, expected);
    }

    @Test
    void handlesWithdrawalFailedWithItsReason() {
        WithdrawalFailedEvent expected = new WithdrawalFailedEvent(paymentId, accountId, AMOUNT, "EUR", "INSUFFICIENT_FUNDS");
        when(service.handleFailed(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(failedConsumer.consume(record("WithdrawalFailed", """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR","reason":"INSUFFICIENT_FUNDS"}
                """.formatted(paymentId, accountId)))).verifyComplete();

        verify(service).handleFailed(eventId, expected);
    }

    @Test
    void ignoresOtherPaymentEventTypes() {
        StepVerifier.create(requestedConsumer.consume(record("DepositRequested", "{}"))).verifyComplete();
        StepVerifier.create(completedConsumer.consume(record("DepositCompleted", "{}"))).verifyComplete();
        StepVerifier.create(failedConsumer.consume(record("PayoutFailed", "{}"))).verifyComplete();

        verifyNoInteractions(service);
    }

    @Test
    void rejectsAnEventWithoutAPaymentId() {
        StepVerifier.create(requestedConsumer.consume(record("WithdrawalRequested", "{}")))
                .expectError(IllegalArgumentException.class).verify();
        StepVerifier.create(completedConsumer.consume(record("WithdrawalCompleted", "{}")))
                .expectError(IllegalArgumentException.class).verify();
        StepVerifier.create(failedConsumer.consume(record("WithdrawalFailed", "{}")))
                .expectError(IllegalArgumentException.class).verify();

        verifyNoInteractions(service);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        return ConsumerRecords.record("payment-events", eventType, eventId, payload);
    }
}
