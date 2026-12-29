package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;

@Import(AbstractWalletKafkaIntegrationTest.AccountEventsTopic.class)
abstract class AbstractWalletKafkaIntegrationTest extends AbstractWalletIntegrationTest {

    protected static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String ACCOUNT_EVENTS_TOPIC = "account-events";
    private static final String WALLET_EVENTS_TOPIC = "wallet-events";

    @TestConfiguration(proxyBeanMethods = false)
    static class AccountEventsTopic {

        @Bean
        NewTopic accountEventsTopic() {
            return TopicBuilder.name(ACCOUNT_EVENTS_TOPIC).partitions(1).replicas(1).build();
        }
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private KafkaContainer kafkaContainer;

    private KafkaConsumer<String, String> walletEventsConsumer;
    private final List<ConsumerRecord<String, String>> publishedRecords = new ArrayList<>();

    @BeforeEach
    void subscribeToWalletEvents() {
        walletEventsConsumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        walletEventsConsumer.subscribe(List.of(WALLET_EVENTS_TOPIC));
    }

    @AfterEach
    void closeConsumer() {
        walletEventsConsumer.close();
    }

    protected void publishAccountEvent(String eventType, UUID key, UUID eventId, Object payload) {
        publishEvent(ACCOUNT_EVENTS_TOPIC, eventType, key, eventId, payload);
    }

    protected void publishEvent(String topic, String eventType, UUID key, UUID eventId, Object payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, key.toString(), objectMapper.writeValueAsString(payload));
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }

    protected OutboxMessage awaitOutboxMessage(UUID aggregateId, WalletEventType eventType) {
        await().atMost(TIMEOUT).until(() -> !outboxMessagesFor(aggregateId, eventType).isEmpty());
        return outboxMessagesFor(aggregateId, eventType).getFirst();
    }

    protected ConsumerRecord<String, String> awaitPublished(UUID key, WalletEventType eventType) {
        await().atMost(TIMEOUT).until(() -> {
            walletEventsConsumer.poll(Duration.ofMillis(500)).forEach(publishedRecords::add);
            return findPublished(key, eventType) != null;
        });
        return findPublished(key, eventType);
    }

    protected String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private ConsumerRecord<String, String> findPublished(UUID key, WalletEventType eventType) {
        return publishedRecords.stream()
                .filter(record -> key.toString().equals(record.key()))
                .filter(record -> eventType.getEventType().equals(headerValue(record, EventHeaders.EVENT_TYPE)))
                .findFirst()
                .orElse(null);
    }
}
