package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.transfer.exception.InvalidTransferStatusTransitionException;
import com.itplamen.digitalwallet.transfer.exception.TransferNotFoundException;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WalletTransferSettledServiceIntegrationTest extends AbstractTransferIntegrationTest {

    private final UUID eventId = UUID.randomUUID();

    @Test
    void completesAPendingTransferAndRecordsAuditInboxAndOutbox() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        transferService.processWalletTransferSettled(eventId, transfer.getId()).block();

        assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.COMPLETED);
        assertThat(reload(transfer).getUpdatedAt()).isNotNull();
        assertThat(auditLogsFor(transfer)).singleElement().satisfies(auditLog -> {
            assertThat(auditLog.getFromStatus()).isEqualTo(TransferStatus.PENDING);
            assertThat(auditLog.getToStatus()).isEqualTo(TransferStatus.COMPLETED);
            assertThat(auditLog.getReason()).isEqualTo("WalletTransferSettled");
        });
        assertThat(outboxMessagesFor(transfer)).singleElement().satisfies(message -> {
            assertThat(message.getEventType()).isEqualTo(TransferEventType.TRANSFER_COMPLETED.getEventType());
            assertThat(message.getAggregateType()).isEqualTo("Transfer");
            assertThat(message.getAggregateId()).isEqualTo(transfer.getId().toString());
        });
        assertThat(inboxMessagesFor(eventId)).hasSize(1);
    }

    @Test
    void handlesADeliveredEventOnlyOnce() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);

        transferService.processWalletTransferSettled(eventId, transfer.getId()).block();
        Long versionAfterFirstDelivery = reload(transfer).getVersion();
        transferService.processWalletTransferSettled(eventId, transfer.getId()).block();

        assertThat(reload(transfer).getVersion()).isEqualTo(versionAfterFirstDelivery);
        assertThat(auditLogsFor(transfer)).hasSize(1);
        assertThat(outboxMessagesFor(transfer)).hasSize(1);
        assertThat(inboxMessagesFor(eventId)).hasSize(1);
    }

    @Test
    void doesNotEmitAnotherEventWhenTheTransferIsAlreadyCompleted() {
        Transfer transfer = createTransfer(TransferStatus.COMPLETED);

        transferService.processWalletTransferSettled(eventId, transfer.getId()).block();

        assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.COMPLETED);
        assertThat(reload(transfer).getVersion()).isEqualTo(transfer.getVersion() == null ? 0L : transfer.getVersion());
        assertThat(auditLogsFor(transfer)).isEmpty();
        assertThat(outboxMessagesFor(transfer)).isEmpty();
    }

    @Test
    void refusesToCompleteAFailedTransferAndRollsBackTheInboxRecord() {
        Transfer transfer = createTransfer(TransferStatus.FAILED);

        assertThatThrownBy(() -> transferService.processWalletTransferSettled(eventId, transfer.getId()).block())
                .isInstanceOf(InvalidTransferStatusTransitionException.class)
                .hasMessageContaining("FAILED -> COMPLETED");

        assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.FAILED);
        assertThat(auditLogsFor(transfer)).isEmpty();
        assertThat(outboxMessagesFor(transfer)).isEmpty();
        assertThat(inboxMessagesFor(eventId)).isEmpty();
    }

    @Test
    void failsForAnUnknownTransferAndRollsBackTheInboxRecord() {
        UUID unknownTransferId = UUID.randomUUID();

        assertThatThrownBy(() -> transferService.processWalletTransferSettled(eventId, unknownTransferId).block())
                .isInstanceOf(TransferNotFoundException.class)
                .hasMessage("Transfer not found: " + unknownTransferId);

        assertThat(inboxMessagesFor(eventId)).isEmpty();
    }
}
