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
class TransferOperationStatusIntegrationTest {

    private static final String TOPIC = "transfer-events";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private OperationStatusRepository operationStatusRepository;
    @Autowired
    private ReactiveMongoTemplate mongoTemplate;

    private final UUID transferId = UUID.randomUUID();
    private final UUID sourceAccountId = UUID.randomUUID();
    private final UUID targetAccountId = UUID.randomUUID();

    @Test
    void storesARequestedTransferAsPending() {
        publishRequested(UUID.randomUUID());

        OperationStatus view = awaitStatus(OperationState.PENDING);
        assertThat(view.getKind()).isEqualTo(OperationKind.TRANSFER);
        assertThat(view.getAmount()).isEqualByComparingTo("25.50");
        assertThat(view.getCurrency()).isEqualTo("EUR");
        assertThat(view.getSourceAccountId()).isEqualTo(sourceAccountId);
        assertThat(view.getTargetAccountId()).isEqualTo(targetAccountId);
        assertThat(view.getFailureReason()).isNull();
        assertThat(view.getCreatedAt()).isNotNull();
        assertThat(view.getUpdatedAt()).isNotNull();
    }

    @Test
    void movesAPendingTransferToCompletedKeepingItsCreationTime() {
        publishRequested(UUID.randomUUID());
        OperationStatus pending = awaitStatus(OperationState.PENDING);

        publishCompleted(UUID.randomUUID());

        OperationStatus completed = awaitStatus(OperationState.COMPLETED);
        assertThat(completed.getCreatedAt()).isEqualTo(pending.getCreatedAt());
        assertThat(completed.getUpdatedAt()).isAfterOrEqualTo(pending.getUpdatedAt());
        assertThat(completed.getFailureReason()).isNull();
    }

    @Test
    void movesAPendingTransferToFailedWithItsReason() {
        publishRequested(UUID.randomUUID());
        OperationStatus pending = awaitStatus(OperationState.PENDING);

        publishFailed(UUID.randomUUID(), "INSUFFICIENT_FUNDS");

        OperationStatus failed = awaitStatus(OperationState.FAILED);
        assertThat(failed.getFailureReason()).isEqualTo("INSUFFICIENT_FUNDS");
        assertThat(failed.getCreatedAt()).isEqualTo(pending.getCreatedAt());
        assertThat(failed.getAmount()).isEqualByComparingTo("25.50");
    }

    @Test
    void storesAFailedTransferEvenWhenTheRequestWasNeverSeen() {
        publishFailed(UUID.randomUUID(), "ACCOUNT_NOT_FOUND");

        OperationStatus failed = awaitStatus(OperationState.FAILED);
        assertThat(failed.getKind()).isEqualTo(OperationKind.TRANSFER);
        assertThat(failed.getFailureReason()).isEqualTo("ACCOUNT_NOT_FOUND");
        assertThat(failed.getSourceAccountId()).isEqualTo(sourceAccountId);
        assertThat(failed.getTargetAccountId()).isEqualTo(targetAccountId);
        assertThat(failed.getCreatedAt()).isNotNull();
    }

    @Test
    void doesNotMoveAFinishedTransferBackToPendingWhenTheRequestIsRedeliveredLate() {
        publishCompleted(UUID.randomUUID());
        awaitStatus(OperationState.COMPLETED);

        publishRequested(UUID.randomUUID());

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(operationStatusRepository.findById(transferId).block().getStatus()).isEqualTo(OperationState.COMPLETED));
    }

    @Test
    void recordsARequestedEventInTheInboxOnlyOnceWhenRedelivered() {
        UUID eventId = UUID.randomUUID();

        publishRequested(eventId);
        publishRequested(eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(operationStatusRepository.findById(transferId).block()).isNotNull();
            assertThat(mongoTemplate.findAll(InboxMessage.class).filter(m -> m.getId().eventId().equals(eventId))
                    .collectList().block()).hasSize(1);
        });
    }

    private OperationStatus awaitStatus(OperationState state) {
        await().atMost(TIMEOUT).until(() -> {
            OperationStatus view = operationStatusRepository.findById(transferId).block();
            return view != null && view.getStatus() == state;
        });
        return operationStatusRepository.findById(transferId).block();
    }

    private void publishRequested(UUID eventId) {
        publish("TransferRequested", eventId, """
                {"id":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(transferId, sourceAccountId, targetAccountId));
    }

    private void publishCompleted(UUID eventId) {
        publish("TransferCompleted", eventId, """
                {"transferId":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(transferId, sourceAccountId, targetAccountId));
    }

    private void publishFailed(UUID eventId, String reason) {
        publish("TransferFailed", eventId, """
                {"transferId":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR","reason":"%s"}
                """.formatted(transferId, sourceAccountId, targetAccountId, reason));
    }

    private void publish(String eventType, UUID eventId, String payload) {
        KafkaTestPublisher.publish(kafkaTemplate, TOPIC, transferId.toString(), eventType, eventId, payload);
    }
}
