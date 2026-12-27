package com.itplamen.digitalwallet.transfer.unit.service;

import com.itplamen.digitalwallet.transfer.service.TransferAuditService;
import com.itplamen.digitalwallet.transfer.entity.AuditLog;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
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
    void recordInitiatedStoresTransitionFromNothingToPending() {
        UUID transferId = UUID.randomUUID();
        Transfer transfer = Transfer.builder().id(transferId).status(TransferStatus.PENDING).build();
        when(auditLogRepository.save(any(AuditLog.class))).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        Instant before = Instant.now();

        StepVerifier.create(transferAuditService.recordInitiated(transfer)).verifyComplete();

        ArgumentCaptor<AuditLog> captor = ArgumentCaptor.forClass(AuditLog.class);
        verify(auditLogRepository).save(captor.capture());
        AuditLog auditLog = captor.getValue();
        assertThat(auditLog.getTransferId()).isEqualTo(transferId);
        assertThat(auditLog.getFromStatus()).isNull();
        assertThat(auditLog.getToStatus()).isEqualTo(TransferStatus.PENDING);
        assertThat(auditLog.getReason()).isEqualTo("Transfer initiated");
        assertThat(auditLog.getCreatedAt()).isBetween(before, Instant.now());
    }
}
