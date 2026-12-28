package com.itplamen.digitalwallet.transfer.unit.service;

import com.itplamen.digitalwallet.platform.idempotency.service.IdempotentExecutor;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.transfer.exception.InvalidTransferStatusTransitionException;
import com.itplamen.digitalwallet.transfer.exception.TransferNotFoundException;
import com.itplamen.digitalwallet.transfer.mapper.TransferMapper;
import com.itplamen.digitalwallet.transfer.repository.TransferRepository;
import com.itplamen.digitalwallet.transfer.service.TransferAuditService;
import com.itplamen.digitalwallet.transfer.service.TransferEventOutboxService;
import com.itplamen.digitalwallet.transfer.service.TransferService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferServiceWalletSettledTest {

    private static final String CONSUMER = "transfer-wallet-settled";
    private static final UUID EVENT_ID = UUID.randomUUID();

    @Mock
    private TransferRepository transferRepository;
    @Mock
    private TransferMapper transferMapper;
    @Mock
    private TransferAuditService transferAuditService;
    @Mock
    private TransferEventOutboxService transferEventOutboxService;
    @Mock
    private IdempotentExecutor idempotentExecutor;
    @Mock
    private InboxMessageProcessor inboxMessageProcessor;

    private TransferService transferService;
    private UUID transferId;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        transferService = new TransferService(
                transferRepository, transferMapper, transferAuditService, transferEventOutboxService,
                idempotentExecutor, inboxMessageProcessor);
        transferId = UUID.randomUUID();

        lenient().when(inboxMessageProcessor.process(eq(EVENT_ID), eq(CONSUMER), any())).thenAnswer(invocation -> {
            Supplier<Mono<Void>> operation = invocation.getArgument(2);
            return operation.get();
        });
        lenient().when(transferRepository.save(any(Transfer.class))).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        lenient().when(transferAuditService.recordStatusTransition(any(), any(), any(), any(), any())).thenReturn(Mono.empty());
        lenient().when(transferEventOutboxService.saveCompleted(any(Transfer.class))).thenReturn(Mono.empty());
    }

    @Test
    void completesAPendingTransfer() {
        Transfer transfer = transfer(TransferStatus.PENDING);
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer));
        Instant before = Instant.now();

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId)).verifyComplete();

        ArgumentCaptor<Transfer> saved = ArgumentCaptor.forClass(Transfer.class);
        verify(transferRepository).save(saved.capture());
        assertThat(saved.getValue().getId()).isEqualTo(transferId);
        assertThat(saved.getValue().getStatus()).isEqualTo(TransferStatus.COMPLETED);
        assertThat(saved.getValue().getUpdatedAt()).isBetween(before, Instant.now());
    }

    @Test
    void recordsThePendingToCompletedTransitionInTheAuditLog() {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId)).verifyComplete();

        ArgumentCaptor<Instant> occurredAt = ArgumentCaptor.forClass(Instant.class);
        verify(transferAuditService).recordStatusTransition(
                eq(transferId), eq(TransferStatus.PENDING), eq(TransferStatus.COMPLETED), eq("WalletTransferSettled"), occurredAt.capture());
        ArgumentCaptor<Transfer> saved = ArgumentCaptor.forClass(Transfer.class);
        verify(transferRepository).save(saved.capture());
        assertThat(occurredAt.getValue()).isEqualTo(saved.getValue().getUpdatedAt());
    }

    @Test
    void storesTransferCompletedForTheCompletedTransfer() {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId)).verifyComplete();

        ArgumentCaptor<Transfer> completed = ArgumentCaptor.forClass(Transfer.class);
        verify(transferEventOutboxService).saveCompleted(completed.capture());
        assertThat(completed.getValue().getId()).isEqualTo(transferId);
        assertThat(completed.getValue().getStatus()).isEqualTo(TransferStatus.COMPLETED);
        verify(transferEventOutboxService, never()).saveFailed(any(), any());
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyConsumed() {
        when(inboxMessageProcessor.process(eq(EVENT_ID), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId)).verifyComplete();

        verifyNoInteractions(transferRepository, transferAuditService, transferEventOutboxService);
    }

    @Test
    void leavesAnAlreadyCompletedTransferUntouched() {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.COMPLETED)));

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId)).verifyComplete();

        verify(transferRepository, never()).save(any());
        verifyNoInteractions(transferAuditService, transferEventOutboxService);
    }

    @Test
    void refusesToCompleteAFailedTransfer() {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.FAILED)));

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(InvalidTransferStatusTransitionException.class)
                        .hasMessageContaining("FAILED -> COMPLETED"))
                .verify();

        verify(transferRepository, never()).save(any());
        verifyNoInteractions(transferAuditService, transferEventOutboxService);
    }

    @Test
    void failsWhenTheTransferDoesNotExist() {
        when(transferRepository.findById(transferId)).thenReturn(Mono.empty());

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(TransferNotFoundException.class)
                        .hasMessage("Transfer not found: " + transferId))
                .verify();

        verifyNoInteractions(transferAuditService, transferEventOutboxService);
    }

    @Test
    void propagatesAuditFailure() {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));
        when(transferAuditService.recordStatusTransition(any(), any(), any(), any(), any()))
                .thenReturn(Mono.error(new IllegalStateException("audit failed")));

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId))
                .expectErrorMessage("audit failed")
                .verify();
    }

    @Test
    void propagatesOutboxFailure() {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));
        when(transferEventOutboxService.saveCompleted(any(Transfer.class)))
                .thenReturn(Mono.error(new IllegalStateException("outbox failed")));

        StepVerifier.create(transferService.processWalletTransferSettled(EVENT_ID, transferId))
                .expectErrorMessage("outbox failed")
                .verify();
    }

    private Transfer transfer(TransferStatus status) {
        return Transfer.builder()
                .id(transferId)
                .sourceAccountId(UUID.randomUUID())
                .targetAccountId(UUID.randomUUID())
                .amount(new BigDecimal("25.50"))
                .currency("EUR")
                .status(status)
                .createdAt(Instant.now())
                .version(0L)
                .build();
    }
}
