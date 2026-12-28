package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.transfer.entity.AuditLog;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class WalletTransferNotSettledKafkaIntegrationTest extends AbstractTransferKafkaIntegrationTest {

    private static final String WALLET_TRANSFER_NOT_SETTLED = "WalletTransferNotSettled";
    private static final String NOT_SETTLED_CONSUMER = "transfer-wallet-not-settled";

    @ParameterizedTest
    @ValueSource(strings = {
            "SOURCE_AND_TARGET_ACCOUNTS_MUST_DIFFER",
            "SOURCE_WALLET_NOT_FOUND",
            "TARGET_WALLET_NOT_FOUND",
            "SOURCE_WALLET_CURRENCY_MISMATCH",
            "TARGET_WALLET_CURRENCY_MISMATCH",
            "INSUFFICIENT_FUNDS"})
    void failsThePendingTransferWithTheWalletReason(String reason) {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishNotSettled(transfer, reason);

        await().atMost(TIMEOUT).until(() -> reload(transfer).getStatus() == TransferStatus.FAILED);
        assertThat(reload(transfer).getUpdatedAt()).isNotNull();
        await().atMost(TIMEOUT).until(() -> !auditLogsFor(transfer).isEmpty());
        assertThat(auditLogsFor(transfer)).singleElement().satisfies((AuditLog auditLog) -> {
            assertThat(auditLog.getFromStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLog.getToStatus()).isEqualTo(TransferStatus.FAILED);
            assertThat(auditLog.getReason()).isEqualTo(reason);
        });
    }

    @Test
    void storesTransferFailedWithTheReasonInTheOutbox() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishNotSettled(transfer, "INSUFFICIENT_FUNDS");

        OutboxMessage message = awaitOutboxMessage(transfer, TransferEventType.TRANSFER_FAILED);
        assertThat(message.getAggregateType()).isEqualTo("Transfer");
        assertThat(message.getAggregateId()).isEqualTo(transfer.getId().toString());
        JsonNode payload = json(message.getPayload().asString());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.getSourceAccountId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.getTargetAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(payload.get("reason").asString()).isEqualTo("INSUFFICIENT_FUNDS");
        assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_COMPLETED)).isEmpty();
    }

    @Test
    void publishesTransferFailedWithTheReasonToTransferEvents() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishNotSettled(transfer, "TARGET_WALLET_NOT_FOUND");

        ConsumerRecord<String, String> published = awaitPublished(transfer, TransferEventType.TRANSFER_FAILED);
        assertThat(published.key()).isEqualTo(transfer.getId().toString());
        assertThat(headerValue(published, EventHeaders.EVENT_TYPE)).isEqualTo("TransferFailed");
        JsonNode payload = json(published.value());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("reason").asString()).isEqualTo("TARGET_WALLET_NOT_FOUND");
    }

    @Test
    void storesTheConsumedEventInTheInbox() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishNotSettled(transfer, "INSUFFICIENT_FUNDS");

        await().atMost(TIMEOUT).until(() -> !inboxMessagesFor(eventId, NOT_SETTLED_CONSUMER).isEmpty());
        assertThat(inboxMessagesFor(eventId, NOT_SETTLED_CONSUMER)).singleElement()
                .satisfies(message -> assertThat(message.getProcessedAt()).isNotNull());
    }

    @Test
    void failsTheTransferOnlyOnceWhenTheEventIsRedelivered() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);
        publishNotSettled(transfer, "INSUFFICIENT_FUNDS");
        awaitOutboxMessage(transfer, TransferEventType.TRANSFER_FAILED);

        publishNotSettled(transfer, "INSUFFICIENT_FUNDS");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.FAILED);
            assertThat(auditLogsFor(transfer)).hasSize(1);
            assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_FAILED)).hasSize(1);
            assertThat(inboxMessagesFor(eventId, NOT_SETTLED_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void doesNotFailAnAlreadyCompletedTransfer() {
        Transfer transfer = createTransfer(TransferStatus.COMPLETED);

        publishNotSettled(transfer, "INSUFFICIENT_FUNDS");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.COMPLETED);
            assertThat(auditLogsFor(transfer)).isEmpty();
            assertThat(outboxMessagesFor(transfer)).isEmpty();
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"transferId\":\"%s\",\"status\":\"NOT_SETTLED\"}",
            "{\"transferId\":\"%s\",\"status\":\"NOT_SETTLED\",\"reason\":null}",
            "{\"transferId\":\"%s\",\"status\":\"NOT_SETTLED\",\"reason\":\"  \"}"})
    void leavesTheTransferPendingWhenTheEventHasNoReason(String payloadTemplate) {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishWalletEvent(WALLET_TRANSFER_NOT_SETTLED, transfer, eventId, payloadTemplate.formatted(transfer.getId()));

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLogsFor(transfer)).isEmpty();
            assertThat(outboxMessagesFor(transfer)).isEmpty();
            assertThat(inboxMessagesFor(eventId, NOT_SETTLED_CONSUMER)).isEmpty();
        });
    }

    private void publishNotSettled(Transfer transfer, String reason) {
        publishWalletEvent(WALLET_TRANSFER_NOT_SETTLED, transfer, eventId, """
                {"transferId":"%s","status":"NOT_SETTLED","reason":"%s"}
                """.formatted(transfer.getId(), reason));
    }
}
