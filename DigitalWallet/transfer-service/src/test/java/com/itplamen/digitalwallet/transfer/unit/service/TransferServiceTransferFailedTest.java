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
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferServiceTransferFailedTest {

    private static final String REASON = "SOME_FAILURE_REASON";
    private static final UUID EVENT_ID = UUID.randomUUID();

    private enum FailureEvent {
        WALLET_TRANSFER_NOT_SETTLED("transfer-wallet-not-settled") {
            Mono<Void> process(TransferService service, UUID eventId, UUID transferId, String reason) {
                return service.processWalletTransferNotSettled(eventId, transferId, reason);
            }
        },
        ACCOUNTS_REJECTED("transfer-accounts-rejected") {
            Mono<Void> process(TransferService service, UUID eventId, UUID transferId, String reason) {
                return service.processAccountsRejected(eventId, transferId, reason);
            }
        };

        private final String inboxConsumer;

        FailureEvent(String inboxConsumer) {
            this.inboxConsumer = inboxConsumer;
        }

        abstract Mono<Void> process(TransferService service, UUID eventId, UUID transferId, String reason);
    }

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

        lenient().when(inboxMessageProcessor.process(eq(EVENT_ID), anyString(), any())).thenAnswer(invocation -> {
            Supplier<Mono<Void>> operation = invocation.getArgument(2);
            return operation.get();
        });
        lenient().when(transferRepository.save(any(Transfer.class))).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        lenient().when(transferAuditService.recordStatusTransition(any(), any(), any(), any(), any())).thenReturn(Mono.empty());
        lenient().when(transferEventOutboxService.saveFailed(any(Transfer.class), any())).thenReturn(Mono.empty());
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void failsAPendingTransfer(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));
        Instant before = Instant.now();

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON)).verifyComplete();

        ArgumentCaptor<Transfer> saved = ArgumentCaptor.forClass(Transfer.class);
        verify(transferRepository).save(saved.capture());
        assertThat(saved.getValue().getStatus()).isEqualTo(TransferStatus.FAILED);
        assertThat(saved.getValue().getUpdatedAt()).isBetween(before, Instant.now());
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void consumesTheEventThroughItsOwnInboxConsumer(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON)).verifyComplete();

        verify(inboxMessageProcessor).process(eq(EVENT_ID), eq(event.inboxConsumer), any());
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void recordsThePendingToFailedTransitionWithTheReasonInTheAuditLog(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON)).verifyComplete();

        verify(transferAuditService).recordStatusTransition(
                eq(transferId), eq(TransferStatus.PENDING), eq(TransferStatus.FAILED), eq(REASON), any(Instant.class));
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void storesTransferFailedWithTheReasonForTheFailedTransfer(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON)).verifyComplete();

        ArgumentCaptor<Transfer> failed = ArgumentCaptor.forClass(Transfer.class);
        verify(transferEventOutboxService).saveFailed(failed.capture(), eq(REASON));
        assertThat(failed.getValue().getId()).isEqualTo(transferId);
        assertThat(failed.getValue().getStatus()).isEqualTo(TransferStatus.FAILED);
        verify(transferEventOutboxService, never()).saveCompleted(any());
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void doesNothingWhenTheEventWasAlreadyConsumed(FailureEvent event) {
        when(inboxMessageProcessor.process(eq(EVENT_ID), eq(event.inboxConsumer), any())).thenReturn(Mono.empty());

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON)).verifyComplete();

        verifyNoInteractions(transferRepository, transferAuditService, transferEventOutboxService);
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void leavesAnAlreadyFailedTransferUntouched(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.FAILED)));

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON)).verifyComplete();

        verify(transferRepository, never()).save(any());
        verifyNoInteractions(transferAuditService, transferEventOutboxService);
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void refusesToFailACompletedTransfer(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.COMPLETED)));

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(InvalidTransferStatusTransitionException.class)
                        .hasMessageContaining("COMPLETED -> FAILED"))
                .verify();

        verify(transferRepository, never()).save(any());
        verifyNoInteractions(transferAuditService, transferEventOutboxService);
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void failsWhenTheTransferDoesNotExist(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.empty());

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON))
                .expectErrorSatisfies(error -> assertThat(error)
                        .isInstanceOf(TransferNotFoundException.class)
                        .hasMessage("Transfer not found: " + transferId))
                .verify();

        verifyNoInteractions(transferAuditService, transferEventOutboxService);
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void propagatesAuditFailure(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));
        when(transferAuditService.recordStatusTransition(any(), any(), any(), any(), any()))
                .thenReturn(Mono.error(new IllegalStateException("audit failed")));

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON))
                .expectErrorMessage("audit failed")
                .verify();
    }

    @ParameterizedTest
    @EnumSource(FailureEvent.class)
    void propagatesOutboxFailure(FailureEvent event) {
        when(transferRepository.findById(transferId)).thenReturn(Mono.just(transfer(TransferStatus.PENDING)));
        when(transferEventOutboxService.saveFailed(any(Transfer.class), any()))
                .thenReturn(Mono.error(new IllegalStateException("outbox failed")));

        StepVerifier.create(event.process(transferService, EVENT_ID, transferId, REASON))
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
                .build();
    }
}
