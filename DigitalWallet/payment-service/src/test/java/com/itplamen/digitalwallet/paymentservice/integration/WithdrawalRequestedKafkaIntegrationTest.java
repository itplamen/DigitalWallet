package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.dto.WithdrawalResponse;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class WithdrawalRequestedKafkaIntegrationTest extends AbstractWithdrawalIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KafkaContainer kafkaContainer;

    @Test
    void relaysWithdrawalRequestedToPaymentEventsAndMarksItPublished() {
        UUID withdrawalId = postWithdrawal("10.50", "EUR")
                .expectStatus().isCreated()
                .expectBody(WithdrawalResponse.class)
                .returnResult().getResponseBody()
                .withdrawalId();

        ConsumerRecord<String, String> record = awaitPublished(withdrawalId);

        await().atMost(TIMEOUT).until(() -> outboxMessages().getFirst().getPublishedAt() != null);
        OutboxMessage message = outboxMessages().getFirst();
        assertThat(header(record, EventHeaders.EVENT_TYPE)).isEqualTo("WithdrawalRequested");
        assertThat(header(record, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = objectMapper.readTree(record.value());
        assertThat(payload.get("id").asString()).isEqualTo(withdrawalId.toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(accountId.toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("10.5");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
    }

    private ConsumerRecord<String, String> awaitPublished(UUID withdrawalId) {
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
                return records.stream().anyMatch(record -> withdrawalId.toString().equals(record.key()));
            });
        }
        return records.stream()
                .filter(record -> withdrawalId.toString().equals(record.key()))
                .findFirst()
                .orElseThrow();
    }

    private String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
