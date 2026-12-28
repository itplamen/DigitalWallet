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

class AccountsRejectedKafkaIntegrationTest extends AbstractTransferKafkaIntegrationTest {

    private static final String ACCOUNTS_REJECTED = "AccountsRejected";
    private static final String ACCOUNTS_REJECTED_CONSUMER = "transfer-accounts-rejected";

    @ParameterizedTest
    @ValueSource(strings = {
            "SOURCE_ACCOUNT_NOT_FOUND",
            "TARGET_ACCOUNT_NOT_FOUND",
            "SOURCE_ACCOUNT_SUSPENDED",
            "SOURCE_ACCOUNT_CLOSED",
            "TARGET_ACCOUNT_SUSPENDED",
            "TARGET_ACCOUNT_CLOSED"})
    void failsThePendingTransferWithTheAccountReason(String reason) {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishRejected(transfer, reason);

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

        publishRejected(transfer, "SOURCE_ACCOUNT_SUSPENDED");

        OutboxMessage message = awaitOutboxMessage(transfer, TransferEventType.TRANSFER_FAILED);
        assertThat(message.getAggregateType()).isEqualTo("Transfer");
        assertThat(message.getAggregateId()).isEqualTo(transfer.getId().toString());
        JsonNode payload = json(message.getPayload().asString());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.getSourceAccountId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.getTargetAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(payload.get("reason").asString()).isEqualTo("SOURCE_ACCOUNT_SUSPENDED");
        assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_COMPLETED)).isEmpty();
    }

    @Test
    void publishesTransferFailedWithTheReasonToTransferEvents() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishRejected(transfer, "TARGET_ACCOUNT_CLOSED");

        ConsumerRecord<String, String> published = awaitPublished(transfer, TransferEventType.TRANSFER_FAILED);
        assertThat(published.key()).isEqualTo(transfer.getId().toString());
        assertThat(headerValue(published, EventHeaders.EVENT_TYPE)).isEqualTo("TransferFailed");
        JsonNode payload = json(published.value());
        assertThat(payload.get("transferId").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("reason").asString()).isEqualTo("TARGET_ACCOUNT_CLOSED");
    }

    @Test
    void storesTheConsumedEventInTheInbox() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishRejected(transfer, "SOURCE_ACCOUNT_NOT_FOUND");

        await().atMost(TIMEOUT).until(() -> !inboxMessagesFor(eventId, ACCOUNTS_REJECTED_CONSUMER).isEmpty());
        assertThat(inboxMessagesFor(eventId, ACCOUNTS_REJECTED_CONSUMER)).singleElement()
                .satisfies(message -> assertThat(message.getProcessedAt()).isNotNull());
    }

    @Test
    void failsTheTransferOnlyOnceWhenTheEventIsRedelivered() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);
        publishRejected(transfer, "SOURCE_ACCOUNT_NOT_FOUND");
        awaitOutboxMessage(transfer, TransferEventType.TRANSFER_FAILED);

        publishRejected(transfer, "SOURCE_ACCOUNT_NOT_FOUND");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.FAILED);
            assertThat(auditLogsFor(transfer)).hasSize(1);
            assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_FAILED)).hasSize(1);
            assertThat(inboxMessagesFor(eventId, ACCOUNTS_REJECTED_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void doesNotFailAnAlreadyCompletedTransfer() {
        Transfer transfer = createTransfer(TransferStatus.COMPLETED);

        publishRejected(transfer, "SOURCE_ACCOUNT_SUSPENDED");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.COMPLETED);
            assertThat(auditLogsFor(transfer)).isEmpty();
            assertThat(outboxMessagesFor(transfer)).isEmpty();
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"transferId\":\"%s\"}",
            "{\"transferId\":\"%s\",\"reason\":null}",
            "{\"transferId\":\"%s\",\"reason\":\"  \"}"})
    void leavesTheTransferPendingWhenTheEventHasNoReason(String payloadTemplate) {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishAccountEvent(ACCOUNTS_REJECTED, transfer, eventId, payloadTemplate.formatted(transfer.getId()));

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLogsFor(transfer)).isEmpty();
            assertThat(outboxMessagesFor(transfer)).isEmpty();
            assertThat(inboxMessagesFor(eventId, ACCOUNTS_REJECTED_CONSUMER)).isEmpty();
        });
    }

    @Test
    void ignoresOtherAccountEvents() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        publishAccountEvent("AccountsValidated", transfer, eventId, """
                {"id":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(transfer.getId(), transfer.getSourceAccountId(), transfer.getTargetAccountId()));

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLogsFor(transfer)).isEmpty();
            assertThat(outboxMessagesFor(transfer)).isEmpty();
            assertThat(inboxMessagesFor(eventId, ACCOUNTS_REJECTED_CONSUMER)).isEmpty();
        });
    }

    private void publishRejected(Transfer transfer, String reason) {
        publishAccountEvent(ACCOUNTS_REJECTED, transfer, eventId, """
                {"transferId":"%s","reason":"%s"}
                """.formatted(transfer.getId(), reason));
    }
}
