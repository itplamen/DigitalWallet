package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.TestcontainersConfiguration;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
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
@AutoConfigureWebTestClient
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
abstract class AbstractPaymentSagaIntegrationTest {

    protected static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private WebTestClient webTestClient;
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private KafkaContainer kafkaContainer;
    @Autowired
    protected PaymentRepository paymentRepository;
    @Autowired
    private OutboxMessageRepository outboxMessageRepository;
    @Autowired
    private InboxMessageRepository inboxMessageRepository;
    @Autowired
    protected ObjectMapper objectMapper;
    @Value("${payment.webhook.secret}")
    private String webhookSecret;

    protected Payment payment;

    protected PaymentStatus initialStatus() {
        return PaymentStatus.FUNDS_RESERVED;
    }

    protected PaymentType paymentType() {
        return PaymentType.WITHDRAWAL;
    }

    @BeforeEach
    void createPayment() {
        payment = paymentRepository.save(Payment.builder()
                        .accountId(UUID.randomUUID())
                        .type(paymentType())
                        .amount(new BigDecimal("25.50"))
                        .currency("EUR")
                        .status(initialStatus())
                        .createdAt(Instant.now())
                        .build())
                .block();
    }

    protected void postChargeSucceeded(UUID chargeId) {
        webTestClient.post().uri("/webhooks/charges/succeeded")
                .header("X-Webhook-Secret", webhookSecret)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("chargeId", chargeId, "paymentId", payment.getId()))
                .exchange()
                .expectStatus().isOk();
    }

    protected void postChargeFailed(UUID chargeId, String reason) {
        webTestClient.post().uri("/webhooks/charges/failed")
                .header("X-Webhook-Secret", webhookSecret)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("chargeId", chargeId, "paymentId", payment.getId(), "reason", reason))
                .exchange()
                .expectStatus().isOk();
    }

    protected void postPayoutSucceeded(UUID payoutId) {
        webTestClient.post().uri("/webhooks/payouts/succeeded")
                .header("X-Webhook-Secret", webhookSecret)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("payoutId", payoutId, "paymentId", payment.getId()))
                .exchange()
                .expectStatus().isOk();
    }

    protected void postPayoutFailed(UUID payoutId, String reason) {
        webTestClient.post().uri("/webhooks/payouts/failed")
                .header("X-Webhook-Secret", webhookSecret)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("payoutId", payoutId, "paymentId", payment.getId(), "reason", reason))
                .exchange()
                .expectStatus().isOk();
    }

    protected void publishWalletEvent(String eventType, UUID eventId) {
        publishWalletEvent(eventType, eventId, Map.of(
                "paymentId", payment.getId(),
                "walletId", UUID.randomUUID(),
                "accountId", payment.getAccountId(),
                "amount", payment.getAmount(),
                "currency", payment.getCurrency()));
    }

    protected void publishWalletEvent(String eventType, UUID eventId, Object payload) {
        publishEvent("wallet-events", eventType, eventId, payload);
    }

    protected void publishEvent(String topic, String eventType, UUID eventId, Object payload) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, payment.getId().toString(), objectMapper.writeValueAsString(payload));
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }

    protected Payment reload() {
        return paymentRepository.findById(payment.getId()).block(TIMEOUT);
    }

    protected List<OutboxMessage> outboxMessages() {
        return outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(payment.getId().toString()))
                .collectList()
                .block();
    }

    protected List<InboxMessage> inboxMessages(UUID eventId, String consumer) {
        return inboxMessageRepository.findAll()
                .filter(message -> message.getId().equals(eventId) && consumer.equals(message.getConsumer()))
                .collectList()
                .block();
    }

    protected OutboxMessage awaitPublishedOutboxMessage(String eventType) {
        await().atMost(TIMEOUT).until(() -> outboxMessages().stream()
                .anyMatch(message -> message.getEventType().equals(eventType) && message.getPublishedAt() != null));
        return outboxMessages().stream()
                .filter(message -> message.getEventType().equals(eventType))
                .findFirst()
                .orElseThrow();
    }

    protected ConsumerRecord<String, String> awaitPaymentEvent(String eventType) {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of("payment-events"));
            await().atMost(TIMEOUT).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
                return records.stream().anyMatch(record -> isPaymentEvent(record, eventType));
            });
        }
        return records.stream()
                .filter(record -> isPaymentEvent(record, eventType))
                .findFirst()
                .orElseThrow();
    }

    protected String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    protected JsonNode json(ConsumerRecord<String, String> record) {
        return objectMapper.readTree(record.value());
    }

    private boolean isPaymentEvent(ConsumerRecord<String, String> record, String eventType) {
        return payment.getId().toString().equals(record.key())
                && eventType.equals(header(record, EventHeaders.EVENT_TYPE));
    }
}
