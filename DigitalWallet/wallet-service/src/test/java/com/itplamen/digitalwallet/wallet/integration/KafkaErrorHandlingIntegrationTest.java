package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.DepositConfirmedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.service.DepositCreditService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@TestPropertySource(properties = {"messaging.retry.initial-interval=500ms", "messaging.retry.max-retries=3"})
class KafkaErrorHandlingIntegrationTest extends AbstractWalletKafkaIntegrationTest {

    private static final String TOPIC = "payment-events";
    private static final String DEAD_LETTER_TOPIC = "payment-events-dlt";
    private static final String GROUP = "wallet-service-deposit-confirmed-group";

    @Autowired
    private KafkaContainer kafka;
    @MockitoSpyBean
    private DepositCreditService depositCreditService;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @Test
    void deadLettersADepositWithoutAWalletAfterAllRetries() throws Exception {
        publishDepositConfirmed(confirmed("25.50"));

        ConsumerRecord<String, String> deadLetter = awaitDeadLetter();

        assertThat(headerValue(deadLetter, EventHeaders.EVENT_ID)).isEqualTo(eventId.toString());
        assertThat(headerValue(deadLetter, EventHeaders.EVENT_TYPE)).isEqualTo("DepositConfirmed");
        assertThat(headerValue(deadLetter, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(TOPIC);
        verify(depositCreditService, times(4)).creditWallet(eq(eventId), any());
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(uncommittedRecords()).isZero());
    }

    @Test
    void creditsTheWalletWhenARetrySucceedsAndKeepsConsuming() throws Exception {
        publishDepositConfirmed(confirmed("25.50"));
        verify(depositCreditService, timeout(TIMEOUT.toMillis()).atLeast(2)).creditWallet(eq(eventId), any());
        assertThat(uncommittedRecords()).isEqualTo(1);

        Wallet wallet = createWallet(accountId, "EUR", "100");

        awaitOutboxMessage(paymentId, WalletEventType.WALLET_CREDITED);
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("125.50");

        UUID nextPaymentId = UUID.randomUUID();
        publishEvent(TOPIC, "DepositConfirmed", paymentId, UUID.randomUUID(),
                new DepositConfirmedEvent(nextPaymentId, accountId, BigDecimal.TEN, "EUR"));

        awaitOutboxMessage(nextPaymentId, WalletEventType.WALLET_CREDITED);
    }

    @Test
    void deadLettersAnInvalidEventWithoutRetryingAndKeepsConsuming() throws Exception {
        Wallet wallet = createWallet(accountId, "EUR", "100");

        publishDepositConfirmed(confirmed("-1"));
        UUID validPaymentId = UUID.randomUUID();
        publishEvent(TOPIC, "DepositConfirmed", paymentId, UUID.randomUUID(),
                new DepositConfirmedEvent(validPaymentId, accountId, BigDecimal.TEN, "EUR"));

        awaitDeadLetter();
        awaitOutboxMessage(validPaymentId, WalletEventType.WALLET_CREDITED);
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("110");
        verify(depositCreditService, times(1)).creditWallet(eq(eventId), argThat(event -> event.amount().signum() < 0));
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(uncommittedRecords()).isZero());
    }

    private void publishDepositConfirmed(DepositConfirmedEvent event) {
        publishEvent(TOPIC, "DepositConfirmed", paymentId, eventId, event);
    }

    private DepositConfirmedEvent confirmed(String amount) {
        return new DepositConfirmedEvent(paymentId, accountId, new BigDecimal(amount), "EUR");
    }

    private ConsumerRecord<String, String> awaitDeadLetter() {
        List<ConsumerRecord<String, String>> deadLetters = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of(DEAD_LETTER_TOPIC));
            await().atMost(TIMEOUT).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(record -> {
                    if (eventId.toString().equals(headerValue(record, EventHeaders.EVENT_ID))) {
                        deadLetters.add(record);
                    }
                });
                return !deadLetters.isEmpty();
            });
        }
        return deadLetters.getFirst();
    }

    private long uncommittedRecords() throws Exception {
        try (Admin admin = Admin.create(Map.<String, Object>of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            var committed = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get();
            var partition = new TopicPartition(TOPIC, 0);
            var end = admin.listOffsets(Map.of(partition, OffsetSpec.latest()))
                    .partitionResult(partition).get();
            var offset = committed.get(partition);
            return end.offset() - (offset == null ? 0 : offset.offset());
        }
    }
}
