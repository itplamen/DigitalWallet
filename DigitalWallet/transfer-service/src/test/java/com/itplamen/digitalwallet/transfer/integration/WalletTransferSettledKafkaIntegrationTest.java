package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.transfer.entity.AuditLog;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class WalletTransferSettledKafkaIntegrationTest extends AbstractTransferKafkaIntegrationTest {

    private static final String WALLET_TRANSFER_SETTLED = "WalletTransferSettled";

    @Test
    void marksThePendingTransferCompletedWhenWalletTransferSettledIsConsumed() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        await().atMost(TIMEOUT).until(() -> reload(transfer).getStatus() == TransferStatus.COMPLETED);
        Transfer completed = reload(transfer);
        assertThat(completed.getUpdatedAt()).isNotNull();
        assertThat(completed.getVersion()).isGreaterThan(transfer.getVersion() == null ? -1L : transfer.getVersion());
        assertThat(completed.getAmount()).isEqualByComparingTo("25.50");
        assertThat(completed.getCurrency()).isEqualTo("EUR");
    }

    @Test
    void recordsThePendingToCompletedTransitionInTheAuditLog() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        await().atMost(TIMEOUT).until(() -> !auditLogsFor(transfer).isEmpty());
        assertThat(auditLogsFor(transfer)).singleElement().satisfies((AuditLog auditLog) -> {
            assertThat(auditLog.getFromStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLog.getToStatus()).isEqualTo(TransferStatus.COMPLETED);
            assertThat(auditLog.getReason()).isEqualTo("WalletTransferSettled");
            assertThat(auditLog.getCreatedAt()).isNotNull();
        });
    }

    @Test
    void storesTheConsumedEventInTheInbox() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        await().atMost(TIMEOUT).until(() -> !inboxMessagesFor(eventId).isEmpty());
        assertThat(inboxMessagesFor(eventId)).singleElement().satisfies(message -> {
            assertThat(message.getConsumer()).isEqualTo(WALLET_SETTLED_CONSUMER);
            assertThat(message.getProcessedAt()).isNotNull();
        });
    }

    @Test
    void storesTransferCompletedInTheOutbox() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        OutboxMessage message = awaitOutboxMessage(transfer, TransferEventType.TRANSFER_COMPLETED);
        assertThat(message.getAggregateType()).isEqualTo("Transfer");
        assertThat(message.getAggregateId()).isEqualTo(transfer.getId().toString());
        assertThat(message.getCreatedAt()).isNotNull();
        JsonNode payload = json(message.getPayload().asString());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.getSourceAccountId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.getTargetAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_FAILED)).isEmpty();
    }

    @Test
    void publishesTransferCompletedToTransferEvents() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        OutboxMessage stored = awaitOutboxMessage(transfer, TransferEventType.TRANSFER_COMPLETED);
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_COMPLETED).getFirst().getPublishedAt()).isNotNull());
        ConsumerRecord<String, String> published = awaitPublished(transfer, TransferEventType.TRANSFER_COMPLETED);
        assertThat(published.key()).isEqualTo(transfer.getId().toString());
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(stored.getId().toString());
        JsonNode payload = json(published.value());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.getSourceAccountId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.getTargetAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
    }

    @Test
    void completesTheTransferOnlyOnceWhenTheEventIsRedelivered() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);
        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);
        awaitOutboxMessage(transfer, TransferEventType.TRANSFER_COMPLETED);

        publishWalletEvent(WALLET_TRANSFER_SETTLED, transfer, eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.COMPLETED);
            assertThat(auditLogsFor(transfer)).hasSize(1);
            assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_COMPLETED)).hasSize(1);
            assertThat(inboxMessagesFor(eventId)).hasSize(1);
        });
    }

    @Test
    void ignoresWalletDebitedAndWalletCreditedEvents() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent("WalletDebited", transfer, eventId);
        publishWalletEvent("WalletCredited", transfer, UUID.randomUUID());

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLogsFor(transfer)).isEmpty();
            assertThat(outboxMessagesFor(transfer)).isEmpty();
            assertThat(inboxMessagesFor(eventId)).isEmpty();
        });
    }

    private void publishWalletEvent(String eventType, Transfer transfer, UUID eventId) {
        publishWalletEvent(eventType, transfer, eventId, """
                {"transferId":"%s","status":"COMPLETED","reason":null}
                """.formatted(transfer.getId()));
    }
}
