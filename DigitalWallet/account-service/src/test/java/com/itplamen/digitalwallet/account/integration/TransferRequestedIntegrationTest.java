package com.itplamen.digitalwallet.account.integration;

import com.itplamen.digitalwallet.account.TestcontainersConfiguration;
import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.event.AccountAggregateType;
import com.itplamen.digitalwallet.account.event.AccountEventType;
import com.itplamen.digitalwallet.account.repository.AccountRepository;
import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class TransferRequestedIntegrationTest {

    private static final String TRANSFER_EVENTS_TOPIC = "transfer-events";
    private static final String ACCOUNT_EVENTS_TOPIC = "account-events";
    private static final String TRANSFER_REQUESTED = "TransferRequested";
    private static final String INBOX_CONSUMER = "account-transfer-validator";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @TestConfiguration(proxyBeanMethods = false)
    static class TransferEventsTopic {

        @Bean
        NewTopic transferEventsTopic() {
            return TopicBuilder.name(TRANSFER_EVENTS_TOPIC).partitions(1).replicas(1).build();
        }
    }

    @Autowired
    private AccountRepository accountRepository;
    @Autowired
    private InboxMessageRepository inboxMessageRepository;
    @Autowired
    private OutboxMessageRepository outboxMessageRepository;
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private KafkaContainer kafkaContainer;
    @Autowired
    private ObjectMapper objectMapper;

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

    @Test
    void storesInboxRecordWhenTransferRequestedIsReceived() {
        Transfer transfer = newTransfer(eligibleAccount(), eligibleAccount());

        publishTransferRequested(transfer);

        InboxMessage inboxMessage = awaitInboxMessage(transfer.eventId());
        assertThat(inboxMessage.getConsumer()).isEqualTo(INBOX_CONSUMER);
        assertThat(inboxMessage.getProcessedAt()).isNotNull();
    }

    @Test
    void storesAccountsValidatedInOutboxWhenBothAccountsAreEligible() {
        Transfer transfer = newTransfer(eligibleAccount(), eligibleAccount());

        publishTransferRequested(transfer);

        OutboxMessage message = awaitOutboxMessage(transfer.transferId(), AccountEventType.ACCOUNTS_VALIDATED);
        assertThat(message.getAggregateType()).isEqualTo(AccountAggregateType.TRANSFER.getAggregateType());
        assertThat(message.getAggregateId()).isEqualTo(transfer.transferId().toString());
        assertThat(message.getCreatedAt()).isNotNull();
        JsonNode payload = objectMapper.readTree(message.getPayload().asString());
        assertThat(payload.get("id").asString()).isEqualTo(transfer.transferId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.source().getId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.target().getId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(outboxMessagesFor(transfer.transferId(), AccountEventType.ACCOUNTS_REJECTED)).isEmpty();
    }

    @Test
    void publishesAccountsValidatedToAccountEventsTopic() {
        Transfer transfer = newTransfer(eligibleAccount(), eligibleAccount());

        publishTransferRequested(transfer);

        OutboxMessage message = awaitOutboxMessage(transfer.transferId(), AccountEventType.ACCOUNTS_VALIDATED);
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(outboxMessagesFor(transfer.transferId(), AccountEventType.ACCOUNTS_VALIDATED).getFirst().getPublishedAt()).isNotNull());
        ConsumerRecord<String, String> published = awaitPublished(transfer.transferId(), AccountEventType.ACCOUNTS_VALIDATED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = objectMapper.readTree(published.value());
        assertThat(payload.get("id").asString()).isEqualTo(transfer.transferId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.source().getId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.target().getId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
    }

    @Test
    void processesRedeliveredTransferRequestedOnlyOnce() {
        Transfer transfer = newTransfer(eligibleAccount(), eligibleAccount());
        publishTransferRequested(transfer);
        awaitOutboxMessage(transfer.transferId(), AccountEventType.ACCOUNTS_VALIDATED);

        publishTransferRequested(transfer);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessagesFor(transfer.transferId(), AccountEventType.ACCOUNTS_VALIDATED)).hasSize(1);
            assertThat(inboxMessagesFor(transfer.eventId())).hasSize(1);
        });
    }

    @ParameterizedTest(name = "source {0}, target {1} -> {2}")
    @CsvSource({
            "MISSING,  ACTIVE,   SOURCE_ACCOUNT_NOT_FOUND",
            "ACTIVE,   MISSING,  TARGET_ACCOUNT_NOT_FOUND",
            "SUSPENDED, ACTIVE,  SOURCE_ACCOUNT_SUSPENDED",
            "CLOSED,   ACTIVE,   SOURCE_ACCOUNT_CLOSED",
            "ACTIVE,   SUSPENDED, TARGET_ACCOUNT_SUSPENDED",
            "ACTIVE,   CLOSED,   TARGET_ACCOUNT_CLOSED"})
    void storesAccountsRejectedWithTheReasonInTheOutbox(String sourceState, String targetState, String reason) {
        Transfer transfer = newTransfer(accountIn(sourceState), accountIn(targetState));

        publishTransferRequested(transfer);

        OutboxMessage message = awaitOutboxMessage(transfer.transferId(), AccountEventType.ACCOUNTS_REJECTED);
        assertThat(message.getAggregateType()).isEqualTo(AccountAggregateType.TRANSFER.getAggregateType());
        assertThat(message.getAggregateId()).isEqualTo(transfer.transferId().toString());
        assertThat(message.getCreatedAt()).isNotNull();
        JsonNode payload = objectMapper.readTree(message.getPayload().asString());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.transferId().toString());
        assertThat(payload.get("reason").asString()).isEqualTo(reason);
        assertThat(outboxMessagesFor(transfer.transferId(), AccountEventType.ACCOUNTS_VALIDATED)).isEmpty();
        assertThat(awaitInboxMessage(transfer.eventId()).getConsumer()).isEqualTo(INBOX_CONSUMER);
    }

    @ParameterizedTest(name = "source {0}, target {1} -> {2}")
    @CsvSource({
            "MISSING,  ACTIVE,   SOURCE_ACCOUNT_NOT_FOUND",
            "ACTIVE,   MISSING,  TARGET_ACCOUNT_NOT_FOUND",
            "SUSPENDED, ACTIVE,  SOURCE_ACCOUNT_SUSPENDED",
            "CLOSED,   ACTIVE,   SOURCE_ACCOUNT_CLOSED",
            "ACTIVE,   SUSPENDED, TARGET_ACCOUNT_SUSPENDED",
            "ACTIVE,   CLOSED,   TARGET_ACCOUNT_CLOSED"})
    void publishesAccountsRejectedWithTheReasonToAccountEventsTopic(String sourceState, String targetState, String reason) {
        Transfer transfer = newTransfer(accountIn(sourceState), accountIn(targetState));

        publishTransferRequested(transfer);

        OutboxMessage message = awaitOutboxMessage(transfer.transferId(), AccountEventType.ACCOUNTS_REJECTED);
        ConsumerRecord<String, String> published = awaitPublished(transfer.transferId(), AccountEventType.ACCOUNTS_REJECTED);
        assertThat(published.key()).isEqualTo(transfer.transferId().toString());
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = objectMapper.readTree(published.value());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.transferId().toString());
        assertThat(payload.get("reason").asString()).isNotBlank().isEqualTo(reason);
        assertThat(findPublished(transfer.transferId(), AccountEventType.ACCOUNTS_VALIDATED)).isNull();
    }

    @Test
    void reportsTheSourceAccountFirstWhenBothAccountsAreMissing() {
        Transfer transfer = newTransfer(accountIn("MISSING"), accountIn("MISSING"));

        publishTransferRequested(transfer);

        OutboxMessage message = awaitOutboxMessage(transfer.transferId(), AccountEventType.ACCOUNTS_REJECTED);
        assertThat(objectMapper.readTree(message.getPayload().asString()).get("reason").asString())
                .isEqualTo("SOURCE_ACCOUNT_NOT_FOUND");
    }

    @Test
    void rejectsARedeliveredTransferRequestedOnlyOnce() {
        Transfer transfer = newTransfer(accountIn("SUSPENDED"), accountIn("ACTIVE"));
        publishTransferRequested(transfer);
        awaitOutboxMessage(transfer.transferId(), AccountEventType.ACCOUNTS_REJECTED);

        publishTransferRequested(transfer);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessagesFor(transfer.transferId(), AccountEventType.ACCOUNTS_REJECTED)).hasSize(1);
            assertThat(inboxMessagesFor(transfer.eventId())).hasSize(1);
        });
    }

    private Account eligibleAccount() {
        return accountIn("ACTIVE");
    }

    private Account accountIn(String state) {
        Account account = Account.builder()
                .id(UUID.randomUUID())
                .accountNumber("ACC-" + UUID.randomUUID())
                .customerName("Test Customer")
                .email("customer@example.com")
                .status("MISSING".equals(state) ? AccountStatus.ACTIVE : AccountStatus.valueOf(state))
                .kycChecked(true)
                .transferLimit(new BigDecimal("1000"))
                .createdAt(Instant.now())
                .build();

        return "MISSING".equals(state) ? account : accountRepository.save(account).block();
    }

    private Transfer newTransfer(Account source, Account target) {
        return new Transfer(UUID.randomUUID(), source, target, UUID.randomUUID());
    }

    private void publishTransferRequested(Transfer transfer) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("id", transfer.transferId());
        payload.put("sourceAccountId", transfer.source().getId());
        payload.put("targetAccountId", transfer.target().getId());
        payload.put("amount", new BigDecimal("25.50"));
        payload.put("currency", "EUR");
        payload.put("status", "PENDING");
        payload.put("createdAt", Instant.now());
        payload.put("updatedAt", null);
        payload.put("version", 0);

        ProducerRecord<String, String> record = new ProducerRecord<>(
                TRANSFER_EVENTS_TOPIC, transfer.transferId().toString(), objectMapper.writeValueAsString(payload));
        record.headers().add(EventHeaders.EVENT_TYPE, TRANSFER_REQUESTED.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, transfer.eventId().toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }

    private InboxMessage awaitInboxMessage(UUID eventId) {
        await().atMost(TIMEOUT).until(() -> !inboxMessagesFor(eventId).isEmpty());
        return inboxMessagesFor(eventId).getFirst();
    }

    private List<InboxMessage> inboxMessagesFor(UUID eventId) {
        return inboxMessageRepository.findAll()
                .filter(message -> message.getId().equals(eventId) && INBOX_CONSUMER.equals(message.getConsumer()))
                .collectList()
                .block();
    }

    private OutboxMessage awaitOutboxMessage(UUID transferId, AccountEventType eventType) {
        await().atMost(TIMEOUT).until(() -> !outboxMessagesFor(transferId, eventType).isEmpty());
        return outboxMessagesFor(transferId, eventType).getFirst();
    }

    private List<OutboxMessage> outboxMessagesFor(UUID transferId, AccountEventType eventType) {
        return outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(transferId.toString())
                        && message.getEventType().equals(eventType.getEventType()))
                .collectList()
                .block();
    }

    private ConsumerRecord<String, String> awaitPublished(UUID transferId, AccountEventType eventType) {
        await().atMost(TIMEOUT).until(() -> {
            accountEventsConsumer.poll(Duration.ofMillis(500)).forEach(publishedRecords::add);
            return findPublished(transferId, eventType) != null;
        });
        return findPublished(transferId, eventType);
    }

    private ConsumerRecord<String, String> findPublished(UUID transferId, AccountEventType eventType) {
        return publishedRecords.stream()
                .filter(record -> transferId.toString().equals(record.key()))
                .filter(record -> eventType.getEventType().equals(headerValue(record, EventHeaders.EVENT_TYPE)))
                .findFirst()
                .orElse(null);
    }

    private String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private record Transfer(UUID transferId, Account source, Account target, UUID eventId) { }
}
