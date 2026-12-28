package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.transfer.entity.AuditLog;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class WalletTransferSettledKafkaIntegrationTest extends AbstractTransferIntegrationTest {

    private static final String WALLET_EVENTS_TOPIC = "wallet-events";
    private static final String TRANSFER_EVENTS_TOPIC = "transfer-events";
    private static final String WALLET_TRANSFER_SETTLED = "WalletTransferSettled";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @TestConfiguration(proxyBeanMethods = false)
    static class WalletEventsTopic {

        @Bean
        NewTopic walletEventsTopic() {
            return TopicBuilder.name(WALLET_EVENTS_TOPIC).partitions(1).replicas(1).build();
        }
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private KafkaContainer kafkaContainer;

    private KafkaConsumer<String, String> transferEventsConsumer;
    private final List<ConsumerRecord<String, String>> publishedRecords = new ArrayList<>();
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void subscribeToTransferEvents() {
        transferEventsConsumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        transferEventsConsumer.subscribe(List.of(TRANSFER_EVENTS_TOPIC));
    }

    @AfterEach
    void closeConsumer() {
        transferEventsConsumer.close();
    }

    @Test
    void marksThePendingTransferCompletedWhenWalletTransferSettledIsConsumed() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        await().atMost(TIMEOUT).until(() -> reload(transfer).getStatus() == TransferStatus.COMPLETED);
        Transfer completed = reload(transfer);
        assertThat(completed.getUpdatedAt()).isNotNull();
        assertThat(completed.getVersion()).isGreaterThan(transfer.getVersion() == null ? -1L : transfer.getVersion());
        assertThat(completed.getAmount()).isEqualByComparingTo("25.50");
        assertThat(completed.getCurrency()).isEqualTo("EUR");
    }

    @Test
    void recordsThePendingToCompletedTransitionInTheAuditLog() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        await().atMost(TIMEOUT).until(() -> !auditLogsFor(transfer).isEmpty());
        assertThat(auditLogsFor(transfer)).singleElement().satisfies((AuditLog auditLog) -> {
            assertThat(auditLog.getFromStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLog.getToStatus()).isEqualTo(TransferStatus.COMPLETED);
            assertThat(auditLog.getReason()).isEqualTo("WalletTransferSettled");
            assertThat(auditLog.getCreatedAt()).isNotNull();
        });
    }

    @Test
    void storesTheConsumedEventInTheInbox() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        await().atMost(TIMEOUT).until(() -> !inboxMessagesFor(eventId).isEmpty());
        assertThat(inboxMessagesFor(eventId)).singleElement().satisfies(message -> {
            assertThat(message.getConsumer()).isEqualTo(WALLET_SETTLED_CONSUMER);
            assertThat(message.getProcessedAt()).isNotNull();
        });
    }

    @Test
    void storesTransferCompletedInTheOutbox() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        OutboxMessage message = awaitOutboxMessage(transfer, TransferEventType.TRANSFER_COMPLETED);
        assertThat(message.getAggregateType()).isEqualTo("Transfer");
        assertThat(message.getAggregateId()).isEqualTo(transfer.getId().toString());
        assertThat(message.getCreatedAt()).isNotNull();
        JsonNode payload = json(message.getPayload().asString());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.getSourceAccountId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.getTargetAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_FAILED)).isEmpty();
    }

    @Test
    void publishesTransferCompletedToTransferEvents() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        OutboxMessage stored = awaitOutboxMessage(transfer, TransferEventType.TRANSFER_COMPLETED);
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_COMPLETED).getFirst().getPublishedAt()).isNotNull());
        ConsumerRecord<String, String> published = awaitPublished(transfer, TransferEventType.TRANSFER_COMPLETED);
        assertThat(published.key()).isEqualTo(transfer.getId().toString());
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(stored.getId().toString());
        JsonNode payload = json(published.value());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.getSourceAccountId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.getTargetAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
    }

    @Test
    void completesTheTransferOnlyOnceWhenTheEventIsRedelivered() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);
        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);
        awaitOutboxMessage(transfer, TransferEventType.TRANSFER_COMPLETED);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.COMPLETED);
            assertThat(auditLogsFor(transfer)).hasSize(1);
            assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_COMPLETED)).hasSize(1);
            assertThat(inboxMessagesFor(eventId)).hasSize(1);
        });
    }

    @Test
    void ignoresWalletDebitedAndWalletCreditedEvents() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent("WalletDebited", transfer, eventId);
        publishWalletEvent("WalletCredited", transfer, UUID.randomUUID());

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLogsFor(transfer)).isEmpty();
            assertThat(outboxMessagesFor(transfer)).isEmpty();
            assertThat(inboxMessagesFor(eventId)).isEmpty();
        });
    }

    private void publishWalletEvent(String eventType, Transfer transfer, UUID eventId) {
        String payload = """
                {"transferId":"%s","status":"COMPLETED","reason":null}
                """.formatted(transfer.getId());
        ProducerRecord<String, String> record = new ProducerRecord<>(WALLET_EVENTS_TOPIC, transfer.getId().toString(), payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }

    private OutboxMessage awaitOutboxMessage(Transfer transfer, TransferEventType eventType) {
        await().atMost(TIMEOUT).until(() -> !outboxMessagesFor(transfer, eventType).isEmpty());
        return outboxMessagesFor(transfer, eventType).getFirst();
    }

    private ConsumerRecord<String, String> awaitPublished(Transfer transfer, TransferEventType eventType) {
        await().atMost(TIMEOUT).until(() -> {
            transferEventsConsumer.poll(Duration.ofMillis(500)).forEach(publishedRecords::add);
            return findPublished(transfer, eventType) != null;
        });
        return findPublished(transfer, eventType);
    }

    private ConsumerRecord<String, String> findPublished(Transfer transfer, TransferEventType eventType) {
        return publishedRecords.stream()
                .filter(record -> transfer.getId().toString().equals(record.key()))
                .filter(record -> eventType.getEventType().equals(headerValue(record, EventHeaders.EVENT_TYPE)))
                .findFirst()
                .orElse(null);
    }

    private String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
