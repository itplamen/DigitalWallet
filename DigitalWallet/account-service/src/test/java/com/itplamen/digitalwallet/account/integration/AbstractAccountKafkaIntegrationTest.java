package com.itplamen.digitalwallet.account.integration;

import com.itplamen.digitalwallet.account.TestcontainersConfiguration;
import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.event.AccountEventType;
import com.itplamen.digitalwallet.account.repository.AccountRepository;
import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
abstract class AbstractAccountKafkaIntegrationTest {

    protected static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String ACCOUNT_EVENTS_TOPIC = "account-events";

    @Autowired
    protected AccountRepository accountRepository;
    @Autowired
    protected InboxMessageRepository inboxMessageRepository;
    @Autowired
    protected OutboxMessageRepository outboxMessageRepository;
    @Autowired
    protected ObjectMapper objectMapper;
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private KafkaContainer kafkaContainer;

    private KafkaConsumer<String, String> accountEventsConsumer;
    private final List<ConsumerRecord<String, String>> publishedRecords = new ArrayList<>();

    @BeforeEach
    void subscribeToAccountEvents() {
        accountEventsConsumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        accountEventsConsumer.subscribe(List.of(ACCOUNT_EVENTS_TOPIC));
    }

    @AfterEach
    void closeConsumer() {
        accountEventsConsumer.close();
    }

    protected Account accountIn(String state) {
        Account account = account(state.equals("MISSING") ? AccountStatus.ACTIVE : AccountStatus.valueOf(state), true);
        return state.equals("MISSING") ? account : save(account);
    }

    protected Account account(AccountStatus status, boolean kycChecked) {
        return Account.builder()
                .id(UUID.randomUUID())
                .accountNumber("ACC-" + UUID.randomUUID())
                .customerName("Test Customer")
                .email("customer@example.com")
                .status(status)
                .kycChecked(kycChecked)
                .transferLimit(new BigDecimal("1000"))
                .createdAt(Instant.now())
                .build();
    }

    protected Account save(Account account) {
        return accountRepository.save(account).block();
    }

    protected void publish(String topic, String eventType, UUID key, UUID eventId, Object payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, key.toString(), objectMapper.writeValueAsString(payload));
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }

    protected InboxMessage awaitInboxMessage(UUID eventId, String consumer) {
        await().atMost(TIMEOUT).until(() -> !inboxMessagesFor(eventId, consumer).isEmpty());
        return inboxMessagesFor(eventId, consumer).getFirst();
    }

    protected List<InboxMessage> inboxMessagesFor(UUID eventId, String consumer) {
        return inboxMessageRepository.findAll()
                .filter(message -> message.getId().equals(eventId) && consumer.equals(message.getConsumer()))
                .collectList()
                .block();
    }

    protected OutboxMessage awaitOutboxMessage(UUID aggregateId, AccountEventType eventType) {
        await().atMost(TIMEOUT).until(() -> !outboxMessagesFor(aggregateId, eventType).isEmpty());
        return outboxMessagesFor(aggregateId, eventType).getFirst();
    }

    protected List<OutboxMessage> outboxMessagesFor(UUID aggregateId, AccountEventType eventType) {
        return outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(aggregateId.toString())
                        && message.getEventType().equals(eventType.getEventType()))
                .collectList()
                .block();
    }

    protected ConsumerRecord<String, String> awaitPublished(UUID key, AccountEventType eventType) {
        await().atMost(TIMEOUT).until(() -> {
            accountEventsConsumer.poll(Duration.ofMillis(500)).forEach(publishedRecords::add);
            return findPublished(key, eventType) != null;
        });
        return findPublished(key, eventType);
    }

    protected ConsumerRecord<String, String> findPublished(UUID key, AccountEventType eventType) {
        return publishedRecords.stream()
                .filter(record -> key.toString().equals(record.key()))
                .filter(record -> eventType.getEventType().equals(headerValue(record, EventHeaders.EVENT_TYPE)))
                .findFirst()
                .orElse(null);
    }

    protected String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
