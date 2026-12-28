package com.itplamen.digitalwallet.notificationservice;

import com.itplamen.digitalwallet.notificationservice.dto.NotificationEvent;
import com.itplamen.digitalwallet.notificationservice.entity.NotificationRecord;
import com.itplamen.digitalwallet.notificationservice.repository.NotificationRepository;
import com.itplamen.digitalwallet.notificationservice.repository.RecipientRepository;
import com.itplamen.digitalwallet.notificationservice.service.SseNotificationHub;
import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class TransferCompletedConsumerIntegrationTest {

    private static final String TRANSFER_EVENTS_TOPIC = "transfer-events";
    private static final String TRANSFER_CONSUMER = "notification-transfer-events";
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
        publish("TransferCompleted", eventId);

        awaitNotifications();
        assertThat(notifications())
                .filteredOn(notification -> "EMAIL".equals(notification.getChannel()))
                .extracting(NotificationRecord::getAccountId)
                .containsExactlyInAnyOrder(sourceAccountId, targetAccountId);
        assertThat(notifications())
                .filteredOn(notification -> "EMAIL".equals(notification.getChannel()))
                .allSatisfy(notification -> {
                    assertThat(notification.getTemplate()).isEqualTo("TRANSFER_COMPLETED");
                    assertThat(notification.getStatus()).isEqualTo("SENT");
                    assertThat(notification.getSentAt()).isNotNull();
                });
    }

    @Test
    void pushesTheCompletedTransferToTheConnectedAccountOnly() {
        publish("TransferCompleted", eventId);

        awaitNotifications();
        assertThat(sourceStream).singleElement().satisfies(event -> {
            assertThat(event.eventId()).isEqualTo(eventId);
            assertThat(event.transferId()).isEqualTo(transferId);
            assertThat(event.status()).isEqualTo("COMPLETED");
            assertThat(event.amount()).isEqualByComparingTo("25.50");
            assertThat(event.currency()).isEqualTo("EUR");
        });
        assertThat(sseStatusOf(sourceAccountId)).isEqualTo("SENT");
        assertThat(sseStatusOf(targetAccountId)).isEqualTo("FAILED");
    }

    @Test
    void storesTheConsumedEventInTheInbox() {
        publish("TransferCompleted", eventId);

        await().atMost(TIMEOUT).until(() -> !inboxMessages().isEmpty());
        assertThat(inboxMessages()).singleElement().satisfies(message -> {
            assertThat(message.getConsumer()).isEqualTo(TRANSFER_CONSUMER);
            assertThat(message.getProcessedAt()).isNotNull();
        });
    }

    @Test
    void notifiesOnlyOnceWhenTheEventIsRedelivered() {
        publish("TransferCompleted", eventId);
        awaitNotifications();

        publish("TransferCompleted", eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(notifications()).hasSize(4);
            assertThat(inboxMessages()).hasSize(1);
            assertThat(sourceStream).hasSize(1);
        });
    }

    @Test
    void ignoresTransferEventsOtherThanCompletedAndFailed() {
        publish("TransferRequested", eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(notifications()).isEmpty();
            assertThat(inboxMessages()).isEmpty();
        });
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

    private String sseStatusOf(UUID accountId) {
        return notifications().stream()
                .filter(notification -> "SSE".equals(notification.getChannel()) && accountId.equals(notification.getAccountId()))
                .map(NotificationRecord::getStatus)
                .findFirst().orElseThrow();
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

    private void awaitNotifications() {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(notifications()).hasSize(4));
    }
}
