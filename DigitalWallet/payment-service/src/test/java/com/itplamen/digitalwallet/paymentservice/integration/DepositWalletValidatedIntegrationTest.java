package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.StubBank;
import com.itplamen.digitalwallet.paymentservice.TestcontainersConfiguration;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class DepositWalletValidatedIntegrationTest {

    private static final String INBOX_CONSUMER = "payment-deposit-wallet-validated";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final StubBank BANK = new StubBank();

    @DynamicPropertySource
    static void bankMockUrl(DynamicPropertyRegistry registry) {
        registry.add("bank-mock.base-url", BANK::url);
    }

    @AfterAll
    static void stopBank() {
        BANK.close();
    }

    @Autowired
    private PaymentRepository paymentRepository;
    @Autowired
    private InboxMessageRepository inboxMessageRepository;
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private ObjectMapper objectMapper;

    private final UUID eventId = UUID.randomUUID();
    private final List<PaymentStatus> statusesSeenByTheBank = new CopyOnWriteArrayList<>();
    private Payment payment;

    @BeforeEach
    void createPendingDeposit() {
        payment = paymentRepository.save(Payment.builder()
                        .accountId(UUID.randomUUID())
                        .type(PaymentType.DEPOSIT)
                        .amount(new BigDecimal("25.50"))
                        .currency("EUR")
                        .status(PaymentStatus.PENDING)
                        .createdAt(Instant.now())
                        .build())
                .block();
        BANK.calls().clear();
        BANK.beforeResponding(call -> paymentRepository.findById(payment.getId())
                .doOnNext(current -> statusesSeenByTheBank.add(current.getStatus()))
                .then());
    }

    @Test
    void marksThePaymentWalletValidatedAndRequestsTheChargeAfterTheCommit() {
        publishDepositWalletValidated();

        await().atMost(TIMEOUT).until(() -> !BANK.calls().isEmpty());

        assertThat(statusesSeenByTheBank).containsExactly(PaymentStatus.WALLET_VALIDATED);
        assertThat(reload().getUpdatedAt()).isNotNull();
        assertThat(inboxMessages()).hasSize(1);
        StubBank.Call call = BANK.calls().getFirst();
        assertThat(call.method()).isEqualTo("POST");
        assertThat(call.path()).isEqualTo("/charges");
        assertThat(call.idempotencyKey()).isEqualTo("charge-" + payment.getId());
        JsonNode body = objectMapper.readTree(call.body());
        assertThat(body.get("paymentId").asString()).isEqualTo(payment.getId().toString());
        assertThat(body.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(body.get("currency").asString()).isEqualTo("EUR");
    }

    @Test
    void requestsTheChargeOnlyOnceWhenTheEventIsRedelivered() {
        publishDepositWalletValidated();
        await().atMost(TIMEOUT).until(() -> !BANK.calls().isEmpty());

        publishDepositWalletValidated();

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(BANK.calls()).hasSize(1);
            assertThat(inboxMessages()).hasSize(1);
        });
    }

    private void publishDepositWalletValidated() {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                "wallet-events", payment.getId().toString(), objectMapper.writeValueAsString(Map.of(
                        "paymentId", payment.getId(),
                        "walletId", UUID.randomUUID(),
                        "accountId", payment.getAccountId(),
                        "amount", payment.getAmount(),
                        "currency", payment.getCurrency())));
        record.headers().add(EventHeaders.EVENT_TYPE, "DepositWalletValidated".getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).join();
    }

    private Payment reload() {
        return paymentRepository.findById(payment.getId()).block(TIMEOUT);
    }

    private List<InboxMessage> inboxMessages() {
        return inboxMessageRepository.findAll()
                .filter(message -> message.getId().equals(eventId) && INBOX_CONSUMER.equals(message.getConsumer()))
                .collectList()
                .block();
    }
}
