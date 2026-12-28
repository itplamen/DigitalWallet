package com.itplamen.digitalwallet.transfer.service;

import com.itplamen.digitalwallet.platform.currency.CurrencyCodes;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOperation;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOutcome;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentResult;
import com.itplamen.digitalwallet.platform.idempotency.service.IdempotentExecutor;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.transfer.dto.TransferRequest;
import com.itplamen.digitalwallet.transfer.dto.TransferResponse;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.transfer.exception.InvalidTransferStatusTransitionException;
import com.itplamen.digitalwallet.transfer.exception.TransferNotFoundException;
import com.itplamen.digitalwallet.transfer.mapper.TransferMapper;
import com.itplamen.digitalwallet.transfer.repository.TransferRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class TransferService {

    private final TransferRepository transferRepository;
    private final TransferMapper transferMapper;
    private final TransferAuditService transferAuditService;
    private final TransferEventOutboxService transferEventOutboxService;
    private final IdempotentExecutor idempotentExecutor;
    private final InboxMessageProcessor inboxMessageProcessor;

    private static final int CREATED_RESPONSE_STATUS = 201;
    private static final String WALLET_SETTLED_CONSUMER = "transfer-wallet-settled";
    private static final String WALLET_NOT_SETTLED_CONSUMER = "transfer-wallet-not-settled";
    private static final String ACCOUNTS_REJECTED_CONSUMER = "transfer-accounts-rejected";

    public Mono<IdempotentResult<TransferResponse>> initiateTransfer(String idempotencyKey, TransferRequest request) {
        TransferRequest normalizedRequest = normalize(request);
        return idempotentExecutor.execute(idempotencyKey, new IdempotentOperation<>(
                normalizedRequest,
                CREATED_RESPONSE_STATUS,
                TransferResponse.class,
                () -> createTransfer(normalizedRequest)
                        .map(transfer -> new IdempotentOutcome<>(
                                transfer.getId(), new TransferResponse(transfer.getId(), transfer.getStatus())))));
    }

    private TransferRequest normalize(TransferRequest request) {
        return new TransferRequest(
                request.sourceAccountId(),
                request.targetAccountId(),
                request.amount().stripTrailingZeros(),
                CurrencyCodes.normalize(request.currency()));
    }

    public Mono<Transfer> getTransfer(UUID transferId) {
        return transferRepository.findById(transferId)
                .switchIfEmpty(Mono.error(new TransferNotFoundException(transferId)));
    }
    public Mono<Void> processWalletTransferSettled(UUID eventId, UUID transferId) {
        return inboxMessageProcessor.process(eventId, WALLET_SETTLED_CONSUMER, () ->
                transferRepository.findById(transferId)
                        .switchIfEmpty(Mono.error(new TransferNotFoundException(transferId)))
                        .flatMap(transfer -> {
                            if (transfer.getStatus() == TransferStatus.COMPLETED) {
                                return Mono.empty();
                            }
                            if (!isAllowedTransition(transfer.getStatus(), TransferStatus.COMPLETED)) {
                                return Mono.error(new InvalidTransferStatusTransitionException(
                                        transferId, transfer.getStatus(), TransferStatus.COMPLETED));
                            }

                            Instant now = Instant.now();
                            TransferStatus previousStatus = transfer.getStatus();
                            transfer.setStatus(TransferStatus.COMPLETED);
                            transfer.setUpdatedAt(now);
                            return transferRepository.save(transfer)
                                    .flatMap(saved -> transferAuditService.recordStatusTransition(
                                                    transferId,
                                                    previousStatus,
                                                    TransferStatus.COMPLETED,
                                                    "WalletTransferSettled",
                                                    now)
                                            .then(transferEventOutboxService.saveCompleted(saved)));
                        }));
    }

    public Mono<Void> processAccountsRejected(UUID eventId, UUID transferId, String reason) {
        return processTransferFailed(eventId, transferId, reason, ACCOUNTS_REJECTED_CONSUMER);
    }

    public Mono<Void> processWalletTransferNotSettled(UUID eventId, UUID transferId, String reason) {
        return processTransferFailed(eventId, transferId, reason, WALLET_NOT_SETTLED_CONSUMER);
    }

    private Mono<Void> processTransferFailed(UUID eventId, UUID transferId, String reason, String consumer) {
        return inboxMessageProcessor.process(eventId, consumer, () ->
                transferRepository.findById(transferId)
                        .switchIfEmpty(Mono.error(new TransferNotFoundException(transferId)))
                        .flatMap(transfer -> {
                            if (transfer.getStatus() == TransferStatus.FAILED) {
                                return Mono.empty();
                            }
                            if (!isAllowedTransition(transfer.getStatus(), TransferStatus.FAILED)) {
                                return Mono.error(new InvalidTransferStatusTransitionException(
                                        transferId, transfer.getStatus(), TransferStatus.FAILED));
                            }

                            Instant now = Instant.now();
                            TransferStatus previousStatus = transfer.getStatus();
                            transfer.setStatus(TransferStatus.FAILED);
                            transfer.setUpdatedAt(now);

                            return transferRepository.save(transfer)
                                    .flatMap(saved -> transferAuditService.recordStatusTransition(
                                                    transferId,
                                                    previousStatus,
                                                    TransferStatus.FAILED,
                                                    reason,
                                                    now)
                                            .then(transferEventOutboxService.saveFailed(saved, reason)));
                        }));
    }

    private boolean isAllowedTransition(TransferStatus current, TransferStatus target) {
        if (current == null || target == null) {
            return false;
        }
        return switch (current) {
            case PENDING -> Set.of(
                    TransferStatus.COMPLETED,
                    TransferStatus.FAILED).contains(target);
            case COMPLETED, FAILED -> false;
        };
    }

    private Mono<Transfer> createTransfer(TransferRequest request) {
        Transfer newTransfer = transferMapper.toEntity(request);

        return transferRepository.save(newTransfer)
                .flatMap(savedTransfer -> {
                    return transferAuditService.recordStatusTransition(
                                    savedTransfer.getId(),
                                    null,
                                    TransferStatus.PENDING,
                                    "Transfer initiated",
                                    savedTransfer.getCreatedAt())
                            .then(transferEventOutboxService.saveInitiated(savedTransfer))
                            .thenReturn(savedTransfer);
                })
                .doOnSuccess(transfer -> log.info("Successfully initiated transfer ID: {}", transfer.getId()))
                .doOnError(error -> log.error("Failed to initiate transfer", error));
    }
}