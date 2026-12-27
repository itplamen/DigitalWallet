package com.itplamen.digitalwallet.transfer.service;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.event.TransferEventType;
import com.itplamen.digitalwallet.transfer.mapper.TransferOutboxMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TransferEventOutboxService {

    private static final String AGGREGATE_TYPE = "Transfer";

    private final OutboxMessageRepository outboxMessageRepository;
    private final OutboxMessageWriter outboxMessageWriter;
    private final TransferOutboxMapper transferOutboxMapper;

    public Mono<Void> saveInitiated(Transfer transfer) {
        OutboxMessage outboxMessage = transferOutboxMapper.toTransferRequestedMessage(transfer);
        return outboxMessageRepository.save(outboxMessage).then();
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

    public record TransferCompletedEvent(
            UUID transferId,
            UUID sourceAccountId,
            UUID targetAccountId,
            BigDecimal amount,
            String currency) { }

    public record TransferFailedEvent(
            UUID transferId,
            UUID sourceAccountId,
            UUID targetAccountId,
            BigDecimal amount,
            String currency,
            String reason) { }
}
