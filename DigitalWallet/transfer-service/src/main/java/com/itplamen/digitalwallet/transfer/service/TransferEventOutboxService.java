package com.itplamen.digitalwallet.transfer.service;

import com.itplamen.digitalwallet.contracts.transfer.TransferCompletedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.contracts.transfer.TransferFailedEvent;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.mapper.TransferEventMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

@Service
@RequiredArgsConstructor
public class TransferEventOutboxService {

    private static final String AGGREGATE_TYPE = "Transfer";

    private final OutboxMessageWriter outboxMessageWriter;
    private final TransferEventMapper transferEventMapper;

    public Mono<Void> saveInitiated(Transfer transfer) {
        return outboxMessageWriter.save(
                AGGREGATE_TYPE,
                transfer.getId(),
                TransferEventType.TRANSFER_REQUESTED.getEventType(),
                transferEventMapper.toTransferRequestedEvent(transfer));
    }

    public Mono<Void> saveCompleted(Transfer transfer) {
        return outboxMessageWriter.save(
                AGGREGATE_TYPE,
                transfer.getId(),
                TransferEventType.TRANSFER_COMPLETED.getEventType(),
                new TransferCompletedEvent(
                        transfer.getId(),
                        transfer.getSourceAccountId(),
                        transfer.getTargetAccountId(),
                        transfer.getAmount(),
                        transfer.getCurrency()));
    }

    public Mono<Void> saveFailed(Transfer transfer, String reason) {
        return outboxMessageWriter.save(
                AGGREGATE_TYPE,
                transfer.getId(),
                TransferEventType.TRANSFER_FAILED.getEventType(),
                new TransferFailedEvent(
                        transfer.getId(),
                        transfer.getSourceAccountId(),
                        transfer.getTargetAccountId(),
                        transfer.getAmount(),
                        transfer.getCurrency(),
                        reason));
    }
}
