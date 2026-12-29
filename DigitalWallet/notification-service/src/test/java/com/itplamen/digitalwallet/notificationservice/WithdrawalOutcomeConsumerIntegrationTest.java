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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class WithdrawalOutcomeConsumerIntegrationTest {

    private static final String PAYMENT_EVENTS_TOPIC = "payment-events";
    private static final String PAYMENT_CONSUMER = "notification-payment-events";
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
    private ObjectMapper objectMapper;

    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();
    private final UUID eventId = UUID.randomUUID();
    private final List<NotificationEvent> stream = new CopyOnWriteArrayList<>();

    @BeforeEach
    void registerRecipientAndListenToItsStream() {
        recipientRepository.upsert(accountId, "user@example.com", "User", Instant.now()).block();
        sseNotificationHub.stream(accountId).subscribe(stream::add);
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(nullValues = "none", value = {
            "WithdrawalCompleted, COMPLETED, none",
            "WithdrawalFailed,    FAILED,    AMOUNT_LIMIT_EXCEEDED"})
    void emailsAndPushesTheWithdrawalOutcome(String eventType, String status, String reason) {
        publish(eventType, reason);

        awaitNotifications();
        assertThat(notifications())
                .extracting(NotificationRecord::getChannel, NotificationRecord::getTemplate,
                        NotificationRecord::getStatus, NotificationRecord::getAccountId)
                .containsExactlyInAnyOrder(
                        tuple("EMAIL", "WITHDRAWAL_" + status, "SENT", accountId),
                        tuple("SSE", "WITHDRAWAL_" + status, "SENT", accountId));
        assertThat(stream).singleElement().satisfies(event -> {
            assertThat(event.eventId()).isEqualTo(eventId);
            assertThat(event.paymentId()).isEqualTo(paymentId);
            assertThat(event.transferId()).isNull();
            assertThat(event.status()).isEqualTo(status);
            assertThat(event.reason()).isEqualTo(reason);
            assertThat(event.amount()).isEqualByComparingTo("25.50");
            assertThat(event.currency()).isEqualTo("EUR");
        });
        assertThat(inboxMessages()).singleElement()
                .satisfies(message -> assertThat(message.getConsumer()).isEqualTo(PAYMENT_CONSUMER));
    }

    @Test
    void notifiesOnlyOnceWhenTheEventIsRedelivered() {
        publish("WithdrawalCompleted", null);
        awaitNotifications();

        publish("WithdrawalCompleted", null);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(notifications()).hasSize(2);
            assertThat(inboxMessages()).hasSize(1);
            assertThat(stream).hasSize(1);
        });
    }

    private void publish(String eventType, String reason) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("paymentId", paymentId);
        payload.put("accountId", accountId);
        payload.put("amount", new BigDecimal("25.50"));
        payload.put("currency", "EUR");
        if (reason != null) {
            payload.put("reason", reason);
        }

        ProducerRecord<String, String> record = new ProducerRecord<>(
                PAYMENT_EVENTS_TOPIC, paymentId.toString(), objectMapper.writeValueAsString(payload));
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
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
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(notifications()).hasSize(2));
    }
}
