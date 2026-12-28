package com.itplamen.digitalwallet.queryservice.integration;

import com.itplamen.digitalwallet.queryservice.TestcontainersConfiguration;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.queryservice.entity.InboxMessage;
import com.itplamen.digitalwallet.queryservice.entity.OperationKind;
import com.itplamen.digitalwallet.queryservice.entity.OperationState;
import com.itplamen.digitalwallet.queryservice.entity.OperationStatus;
import com.itplamen.digitalwallet.queryservice.repository.OperationStatusRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class TransferCompletedConsumerIntegrationTest {

    private static final String TRANSFER_EVENTS_TOPIC = "transfer-events";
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
    void storesACompletedTransferInTheOperationStatusView() {
        publish("TransferCompleted", UUID.randomUUID());

        OperationStatus view = awaitView();
        assertThat(view.getKind()).isEqualTo(OperationKind.TRANSFER);
        assertThat(view.getStatus()).isEqualTo(OperationState.COMPLETED);
        assertThat(view.getAmount()).isEqualByComparingTo("25.50");
        assertThat(view.getCurrency()).isEqualTo("EUR");
        assertThat(view.getSourceAccountId()).isEqualTo(sourceAccountId);
        assertThat(view.getTargetAccountId()).isEqualTo(targetAccountId);
        assertThat(view.getUpdatedAt()).isNotNull();
    }

    @Test
    void storesTheAmountAsDecimal128() {
        publish("TransferCompleted", UUID.randomUUID());
        awaitView();

        Object rawAmount = mongoTemplate.getCollection("operation_status")
                .flatMap(collection -> reactor.core.publisher.Mono.from(
                        collection.find(new org.bson.Document("_id", transferId)).first()))
                .block()
                .get("amount");

        assertThat(rawAmount).isInstanceOf(org.bson.types.Decimal128.class);
    }

    @Test
    void recordsTheConsumedEventInTheInboxOnlyOnceWhenRedelivered() {
        UUID eventId = UUID.randomUUID();

        publish("TransferCompleted", eventId);
        publish("TransferCompleted", eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(operationStatusRepository.findById(transferId).block()).isNotNull();
            assertThat(mongoTemplate.findAll(InboxMessage.class).filter(m -> m.getId().eventId().equals(eventId))
                    .collectList().block()).singleElement()
                    .satisfies(message -> assertThat(message.getProcessedAt()).isNotNull());
        });
    }

    @Test
    void ignoresOtherTransferEventTypes() {
        publish("AccountsValidated", UUID.randomUUID());

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(operationStatusRepository.findById(transferId).block()).isNull());
    }

    private OperationStatus awaitView() {
        await().atMost(TIMEOUT).until(() -> operationStatusRepository.findById(transferId).block() != null);
        return operationStatusRepository.findById(transferId).block();
    }

    private void publish(String eventType, UUID eventId) {
        String payload = """
                {"transferId":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(transferId, sourceAccountId, targetAccountId);
        ProducerRecord<String, String> record = new ProducerRecord<>(TRANSFER_EVENTS_TOPIC, transferId.toString(), payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }
}
