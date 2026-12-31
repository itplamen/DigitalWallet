package com.itplamen.digitalwallet.notificationservice;

import com.itplamen.digitalwallet.notificationservice.dto.NotificationEvent;
import com.itplamen.digitalwallet.notificationservice.entity.NotificationRecord;
import com.itplamen.digitalwallet.notificationservice.repository.NotificationRepository;
import com.itplamen.digitalwallet.notificationservice.repository.RecipientRepository;
import com.itplamen.digitalwallet.notificationservice.service.SseNotificationHub;
import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.Map;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class TransferFailedConsumerIntegrationTest {

    private static final String TRANSFER_EVENTS_TOPIC = "transfer-events";
    private static final String TRANSFER_CONSUMER = "notification-transfer-events";
    private static final String REASON = "Insufficient funds";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private NotificationRepository notificationRepository;
    @Autowired
    private RecipientRepository recipientRepository;
    @Autowired
    private InboxMessageRepository inboxMessageRepository;
    @Autowired
    private SseNotificationHub sseNotificationHub;
    @Autowired
    private KafkaContainer kafka;

    private final UUID transferId = UUID.randomUUID();
    private final UUID sourceAccountId = UUID.randomUUID();
    private final UUID targetAccountId = UUID.randomUUID();
    private final UUID eventId = UUID.randomUUID();
    private final List<NotificationEvent> sourceStream = new CopyOnWriteArrayList<>();

    @BeforeEach
    void registerRecipientsAndListenToSourceStream() {
        recipientRepository.upsert(sourceAccountId, "source@example.com", "Source", Instant.now()).block();
        recipientRepository.upsert(targetAccountId, "target@example.com", "Target", Instant.now()).block();
        sseNotificationHub.stream(sourceAccountId).subscribe(sourceStream::add);
    }

    @Test
    void storesAnEmailNotificationForBothAccounts() {
        publish(payload("\"" + REASON + "\""));

        awaitNotifications();
        assertThat(notifications())
                .filteredOn(notification -> "EMAIL".equals(notification.getChannel()))
                .extracting(NotificationRecord::getAccountId)
                .containsExactlyInAnyOrder(sourceAccountId, targetAccountId);
        assertThat(notifications())
                .filteredOn(notification -> "EMAIL".equals(notification.getChannel()))
                .allSatisfy(notification -> {
                    assertThat(notification.getTemplate()).isEqualTo("TRANSFER_FAILED");
                    assertThat(notification.getStatus()).isEqualTo("SENT");
                });
    }

    @Test
    void pushesTheFailedTransferWithItsReasonToTheConnectedAccount() {
        publish(payload("\"" + REASON + "\""));

        awaitNotifications();
        assertThat(sourceStream).singleElement().satisfies(event -> {
            assertThat(event.eventId()).isEqualTo(eventId);
            assertThat(event.transferId()).isEqualTo(transferId);
            assertThat(event.status()).isEqualTo("FAILED");
            assertThat(event.reason()).isEqualTo(REASON);
            assertThat(event.amount()).isEqualByComparingTo("25.50");
            assertThat(event.currency()).isEqualTo("EUR");
        });
    }

    @Test
    void notifiesOnlyOnceWhenTheEventIsRedelivered() {
        publish(payload("\"" + REASON + "\""));
        awaitNotifications();

        publish(payload("\"" + REASON + "\""));

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(notifications()).hasSize(4);
            assertThat(inboxMessages()).singleElement()
                    .satisfies(message -> assertThat(message.getConsumer()).isEqualTo(TRANSFER_CONSUMER));
            assertThat(sourceStream).hasSize(1);
        });
    }

    @Test
    void rejectsAFailedEventWithoutAReason() {
        publish(payload("null"));

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(notifications()).isEmpty();
            assertThat(inboxMessages()).isEmpty();
            assertThat(sourceStream).isEmpty();
        });
    }

    @Test
    void deadLettersAFailedEventWithoutAReason() {
        publish(payload("null"));

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of(TRANSFER_EVENTS_TOPIC + "-dlt"));
            await().atMost(TIMEOUT).until(() -> StreamSupport
                    .stream(consumer.poll(Duration.ofMillis(500)).spliterator(), false)
                    .anyMatch(record -> transferId.toString().equals(record.key())));
        }
    }

    private String payload(String reasonJson) {
        return """
                {"transferId":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR","reason":%s}
                """.formatted(transferId, sourceAccountId, targetAccountId, reasonJson);
    }

    private void publish(String payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>(TRANSFER_EVENTS_TOPIC, transferId.toString(), payload);
        record.headers().add(EventHeaders.EVENT_TYPE, "TransferFailed".getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }

    private List<NotificationRecord> notifications() {
        return notificationRepository.findAll()
                .filter(notification -> eventId.equals(notification.getEventId()))
                .collectList().block();
    }

    private List<InboxMessage> inboxMessages() {
        return inboxMessageRepository.findAll()
                .filter(message -> eventId.equals(message.getId()))
                .collectList().block();
    }

    private void awaitNotifications() {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(notifications()).hasSize(4));
    }
}
