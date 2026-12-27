package com.itplamen.digitalwallet.transfer.unit.service;

import com.itplamen.digitalwallet.transfer.service.TransferAuditService;
import com.itplamen.digitalwallet.transfer.entity.AuditLog;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.transfer.repository.AuditLogRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferAuditServiceTest {

    @Mock
    private AuditLogRepository auditLogRepository;

    @InjectMocks
    private TransferAuditService transferAuditService;

    @Test
    void recordStatusTransitionStoresAuditLogWithGivenValues() {
        UUID transferId = UUID.randomUUID();
        when(auditLogRepository.save(any(AuditLog.class))).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        Instant createdAt = Instant.now();

        StepVerifier.create(transferAuditService.recordStatusTransition(
                transferId, TransferStatus.PENDING, TransferStatus.COMPLETED, "WalletTransferSettled", createdAt)).verifyComplete();

        ArgumentCaptor<AuditLog> captor = ArgumentCaptor.forClass(AuditLog.class);
        verify(auditLogRepository).save(captor.capture());
        AuditLog auditLog = captor.getValue();
        assertThat(auditLog.getTransferId()).isEqualTo(transferId);
        assertThat(auditLog.getFromStatus()).isEqualTo(TransferStatus.PENDING);
        assertThat(auditLog.getToStatus()).isEqualTo(TransferStatus.COMPLETED);
        assertThat(auditLog.getReason()).isEqualTo("WalletTransferSettled");
        assertThat(auditLog.getCreatedAt()).isEqualTo(createdAt);
    }
}
