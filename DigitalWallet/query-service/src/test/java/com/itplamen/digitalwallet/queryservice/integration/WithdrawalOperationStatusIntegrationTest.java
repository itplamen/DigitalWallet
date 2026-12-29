package com.itplamen.digitalwallet.queryservice.integration;

import com.itplamen.digitalwallet.queryservice.TestcontainersConfiguration;
import com.itplamen.digitalwallet.queryservice.entity.InboxMessage;
import com.itplamen.digitalwallet.queryservice.entity.OperationKind;
import com.itplamen.digitalwallet.queryservice.entity.OperationState;
import com.itplamen.digitalwallet.queryservice.entity.OperationStatus;
import com.itplamen.digitalwallet.queryservice.repository.OperationStatusRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class WithdrawalOperationStatusIntegrationTest {

    private static final String TOPIC = "payment-events";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private OperationStatusRepository operationStatusRepository;
    @Autowired
    private ReactiveMongoTemplate mongoTemplate;

    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @Test
    void storesARequestedWithdrawalAsPending() {
        publishRequested(UUID.randomUUID());

        OperationStatus view = awaitStatus(OperationState.PENDING);
        assertThat(view.getKind()).isEqualTo(OperationKind.WITHDRAWAL);
        assertThat(view.getAmount()).isEqualByComparingTo("25.50");
        assertThat(view.getCurrency()).isEqualTo("EUR");
        assertThat(view.getSourceAccountId()).isEqualTo(accountId);
        assertThat(view.getTargetAccountId()).isNull();
        assertThat(view.getFailureReason()).isNull();
        assertThat(view.getCreatedAt()).isNotNull();
    }

    @Test
    void movesAPendingWithdrawalToCompletedKeepingItsCreationTime() {
        publishRequested(UUID.randomUUID());
        OperationStatus pending = awaitStatus(OperationState.PENDING);

        publishCompleted(UUID.randomUUID());

        assertThat(awaitStatus(OperationState.COMPLETED).getCreatedAt()).isEqualTo(pending.getCreatedAt());
    }

    @Test
    void movesAPendingWithdrawalToFailedWithItsReason() {
        publishRequested(UUID.randomUUID());
        awaitStatus(OperationState.PENDING);

        publishFailed(UUID.randomUUID());

        assertThat(awaitStatus(OperationState.FAILED).getFailureReason()).isEqualTo("INSUFFICIENT_FUNDS");
    }

    @Test
    void doesNotMoveAFinishedWithdrawalBackToPendingWhenTheRequestArrivesLate() {
        publishCompleted(UUID.randomUUID());
        awaitStatus(OperationState.COMPLETED);

        UUID lateEventId = UUID.randomUUID();
        publishRequested(lateEventId);

        await().atMost(TIMEOUT).until(() -> inboxEntries(lateEventId) == 1);
        assertThat(operationStatusRepository.findById(paymentId).block().getStatus()).isEqualTo(OperationState.COMPLETED);
    }

    @Test
    void recordsARedeliveredEventOnlyOnce() {
        UUID eventId = UUID.randomUUID();

        publishRequested(eventId);
        publishRequested(eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(operationStatusRepository.findById(paymentId).block()).isNotNull();
            assertThat(inboxEntries(eventId)).isEqualTo(1);
        });
    }

    @Test
    void ignoresOtherPaymentEventTypes() {
        publish("DepositRequested", UUID.randomUUID(), requestedPayload());

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(operationStatusRepository.findById(paymentId).block()).isNull());
    }

    private long inboxEntries(UUID eventId) {
        return mongoTemplate.findAll(InboxMessage.class)
                .filter(message -> message.getId().eventId().equals(eventId))
                .count().block();
    }

    private OperationStatus awaitStatus(OperationState state) {
        await().atMost(TIMEOUT).until(() -> {
            OperationStatus view = operationStatusRepository.findById(paymentId).block();
            return view != null && view.getStatus() == state;
        });
        return operationStatusRepository.findById(paymentId).block();
    }

    private String requestedPayload() {
        return """
                {"id":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, accountId);
    }

    private void publishRequested(UUID eventId) {
        publish("WithdrawalRequested", eventId, requestedPayload());
    }

    private void publishCompleted(UUID eventId) {
        publish("WithdrawalCompleted", eventId, """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, accountId));
    }

    private void publishFailed(UUID eventId) {
        publish("WithdrawalFailed", eventId, """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR","reason":"INSUFFICIENT_FUNDS"}
                """.formatted(paymentId, accountId));
    }

    private void publish(String eventType, UUID eventId, String payload) {
        KafkaTestPublisher.publish(kafkaTemplate, TOPIC, paymentId.toString(), eventType, eventId, payload);
    }
}
