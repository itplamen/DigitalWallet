package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;

@Import(EventTopicsConfiguration.class)
abstract class AbstractTransferKafkaIntegrationTest extends AbstractTransferIntegrationTest {

    static final String WALLET_EVENTS_TOPIC = "wallet-events";
    static final String ACCOUNT_EVENTS_TOPIC = "account-events";
    protected static final String TRANSFER_EVENTS_TOPIC = "transfer-events";
    protected static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private KafkaContainer kafkaContainer;

    private KafkaConsumer<String, String> transferEventsConsumer;
    private final List<ConsumerRecord<String, String>> publishedRecords = new ArrayList<>();

    protected final UUID eventId = UUID.randomUUID();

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

    protected void publishWalletEvent(String eventType, Transfer transfer, UUID eventId, String payload) {
        publish(WALLET_EVENTS_TOPIC, eventType, transfer, eventId, payload);
    }

    protected void publishAccountEvent(String eventType, Transfer transfer, UUID eventId, String payload) {
        publish(ACCOUNT_EVENTS_TOPIC, eventType, transfer, eventId, payload);
    }

    private void publish(String topic, String eventType, Transfer transfer, UUID eventId, String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, transfer.getId().toString(), payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }

    protected OutboxMessage awaitOutboxMessage(Transfer transfer, TransferEventType eventType) {
        await().atMost(TIMEOUT).until(() -> !outboxMessagesFor(transfer, eventType).isEmpty());
        return outboxMessagesFor(transfer, eventType).getFirst();
    }

    protected ConsumerRecord<String, String> awaitPublished(Transfer transfer, TransferEventType eventType) {
        await().atMost(TIMEOUT).until(() -> {
            transferEventsConsumer.poll(Duration.ofMillis(500)).forEach(publishedRecords::add);
            return findPublished(transfer, eventType) != null;
        });
        return findPublished(transfer, eventType);
    }

    protected String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private ConsumerRecord<String, String> findPublished(Transfer transfer, TransferEventType eventType) {
        return publishedRecords.stream()
                .filter(record -> transfer.getId().toString().equals(record.key()))
                .filter(record -> eventType.getEventType().equals(headerValue(record, EventHeaders.EVENT_TYPE)))
                .findFirst()
                .orElse(null);
    }
}
