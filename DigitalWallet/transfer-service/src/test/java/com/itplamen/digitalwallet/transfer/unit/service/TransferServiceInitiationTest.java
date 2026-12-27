package com.itplamen.digitalwallet.transfer.unit.service;

import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOperation;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOutcome;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentResult;
import com.itplamen.digitalwallet.platform.idempotency.service.IdempotentExecutor;
import com.itplamen.digitalwallet.transfer.dto.TransferRequest;
import com.itplamen.digitalwallet.transfer.dto.TransferResponse;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.transfer.mapper.TransferMapper;
import com.itplamen.digitalwallet.transfer.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.transfer.repository.TransferRepository;
import com.itplamen.digitalwallet.transfer.service.TransferAuditService;
import com.itplamen.digitalwallet.transfer.service.TransferEventOutboxService;
import com.itplamen.digitalwallet.transfer.service.TransferService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mapstruct.factory.Mappers;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferServiceInitiationTest {

    private static final String IDEMPOTENCY_KEY = "key-1";

    @Mock
    private TransferRepository transferRepository;
    @Mock
    private TransferAuditService transferAuditService;
    @Mock
    private TransferEventOutboxService transferEventOutboxService;
    @Mock
    private IdempotentExecutor idempotentExecutor;
    @Mock
    private InboxMessageRepository inboxMessageRepository;
    @Mock
    private TransactionalOperator transactionalOperator;

    private TransferService transferService;
    private UUID transferId;

    @BeforeEach
    void setUp() {
        transferService = new TransferService(
                transferRepository,
                Mappers.getMapper(TransferMapper.class),
                transferAuditService,
                transferEventOutboxService,
                idempotentExecutor,
                inboxMessageRepository,
                transactionalOperator);
        transferId = UUID.randomUUID();

        lenient().when(idempotentExecutor.execute(eq(IDEMPOTENCY_KEY), any(IdempotentOperation.class)))
                .thenAnswer(invocation -> runAction(invocation.getArgument(1)));
        lenient().when(transferRepository.save(any(Transfer.class))).thenAnswer(invocation -> {
            Transfer transfer = invocation.getArgument(0);
            transfer.setId(transferId);
            return Mono.just(transfer);
        });
        lenient().when(transferAuditService.recordStatusTransition(any(), any(), any(), any(), any())).thenReturn(Mono.empty());
        lenient().when(transferEventOutboxService.saveInitiated(any(Transfer.class))).thenReturn(Mono.empty());
    }

    @Test
    void initiatesPendingTransferAndRespondsWithCreated() {
        TransferRequest request = request(new BigDecimal("10.50"), "EUR");

        StepVerifier.create(transferService.initiateTransfer(IDEMPOTENCY_KEY, request))
                .assertNext(result -> {
                    assertThat(result.responseStatus()).isEqualTo(201);
                    assertThat(result.response()).isEqualTo(new TransferResponse(transferId, TransferStatus.PENDING));
                })
                .verifyComplete();

        ArgumentCaptor<Transfer> captor = ArgumentCaptor.forClass(Transfer.class);
        verify(transferRepository).save(captor.capture());
        Transfer saved = captor.getValue();
        assertThat(saved.getSourceAccountId()).isEqualTo(request.sourceAccountId());
        assertThat(saved.getTargetAccountId()).isEqualTo(request.targetAccountId());
        assertThat(saved.getAmount()).isEqualByComparingTo("10.50");
        assertThat(saved.getCurrency()).isEqualTo("EUR");
        assertThat(saved.getStatus()).isEqualTo(TransferStatus.PENDING);
    }

    @Test
    void recordsAuditLogAndOutboxEventForTheSavedTransfer() {
        StepVerifier.create(transferService.initiateTransfer(IDEMPOTENCY_KEY, request(BigDecimal.TEN, "EUR")))
                .expectNextCount(1)
                .verifyComplete();

        InOrder inOrder = inOrder(transferRepository, transferAuditService, transferEventOutboxService);
        inOrder.verify(transferRepository).save(any(Transfer.class));
        inOrder.verify(transferAuditService).recordStatusTransition(
                eq(transferId), isNull(), eq(TransferStatus.PENDING), eq("Transfer initiated"), any());
        inOrder.verify(transferEventOutboxService).saveInitiated(argThatHasId());
    }

    @Test
    void normalizesAmountAndCurrencyBeforeHandingRequestToExecutor() {
        StepVerifier.create(transferService.initiateTransfer(IDEMPOTENCY_KEY, request(new BigDecimal("10.500"), "eur")))
                .expectNextCount(1)
                .verifyComplete();

        ArgumentCaptor<IdempotentOperation<TransferRequest, TransferResponse>> captor =
                ArgumentCaptor.forClass(IdempotentOperation.class);
        verify(idempotentExecutor).execute(eq(IDEMPOTENCY_KEY), captor.capture());
        IdempotentOperation<TransferRequest, TransferResponse> operation = captor.getValue();
        assertThat(operation.request().amount()).isEqualTo(new BigDecimal("10.5"));
        assertThat(operation.request().currency()).isEqualTo("EUR");
        assertThat(operation.responseStatus()).isEqualTo(201);
        assertThat(operation.responseType()).isEqualTo(TransferResponse.class);
    }

    @Test
    void propagatesFailureWhenAuditLogCannotBeRecorded() {
        when(transferAuditService.recordStatusTransition(any(), any(), any(), any(), any()))
                .thenReturn(Mono.error(new IllegalStateException("audit failed")));

        StepVerifier.create(transferService.initiateTransfer(IDEMPOTENCY_KEY, request(BigDecimal.TEN, "EUR")))
                .expectErrorMessage("audit failed")
                .verify();
    }

    private TransferRequest request(BigDecimal amount, String currency) {
        return new TransferRequest(UUID.randomUUID(), UUID.randomUUID(), amount, currency);
    }

    private Transfer argThatHasId() {
        return argThat(transfer -> transferId.equals(transfer.getId()));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Mono<IdempotentResult<?>> runAction(IdempotentOperation operation) {
        return ((Mono<IdempotentOutcome<?>>) operation.action().get())
                .map(outcome -> new IdempotentResult<>(outcome.response(), operation.responseStatus()));
    }
}
