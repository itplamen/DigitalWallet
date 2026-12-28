package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.transfer.service.TransferAuditService;
import com.itplamen.digitalwallet.transfer.service.TransferEventOutboxService;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;

class WalletTransferSettledRollbackIntegrationTest extends AbstractTransferIntegrationTest {

    @MockitoSpyBean
    private TransferEventOutboxService transferEventOutboxService;
    @MockitoSpyBean
    private TransferAuditService transferAuditService;

    private final UUID eventId = UUID.randomUUID();

    @Test
    void rollsBackTheStatusChangeAuditAndInboxWhenTheOutboxWriteFails() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);
        Long versionBefore = reload(transfer).getVersion();
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(transferEventOutboxService).saveCompleted(any());

        assertThatThrownBy(() -> transferService.processWalletTransferSettled(eventId, transfer.getId()).block())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("outbox failed");

        assertNothingPersisted(transfer, versionBefore);
    }

    @Test
    void rollsBackTheStatusChangeAndInboxWhenTheAuditWriteFails() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);
        Long versionBefore = reload(transfer).getVersion();
        doReturn(Mono.error(new IllegalStateException("audit failed")))
                .when(transferAuditService).recordStatusTransition(any(), any(), any(), any(), any());

        assertThatThrownBy(() -> transferService.processWalletTransferSettled(eventId, transfer.getId()).block())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("audit failed");

        assertNothingPersisted(transfer, versionBefore);
    }

    @Test
    void completesTheTransferOnRetryAfterARolledBackAttempt() {
        Transfer transfer = createTransfer(TransferStatus.PENDING);
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(transferEventOutboxService).saveCompleted(any());
        assertThatThrownBy(() -> transferService.processWalletTransferSettled(eventId, transfer.getId()).block())
                .hasMessage("outbox failed");
        Mockito.reset(transferEventOutboxService);

        transferService.processWalletTransferSettled(eventId, transfer.getId()).block();

        assertThat(reload(transfer).getStatus()).isEqualTo(TransferStatus.COMPLETED);
        assertThat(auditLogsFor(transfer)).hasSize(1);
        assertThat(outboxMessagesFor(transfer, TransferEventType.TRANSFER_COMPLETED)).hasSize(1);
        assertThat(inboxMessagesFor(eventId)).hasSize(1);
    }

    private void assertNothingPersisted(Transfer transfer, Long versionBefore) {
        Transfer reloaded = reload(transfer);
        assertThat(reloaded.getStatus()).isEqualTo(TransferStatus.PENDING);
        assertThat(reloaded.getUpdatedAt()).isNull();
        assertThat(reloaded.getVersion()).isEqualTo(versionBefore);
        assertThat(auditLogsFor(transfer)).isEmpty();
        assertThat(outboxMessagesFor(transfer)).isEmpty();
        assertThat(inboxMessagesFor(eventId)).isEmpty();
    }
}
