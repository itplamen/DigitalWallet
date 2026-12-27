package com.itplamen.digitalwallet.transfer.service;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.event.TransferEventType;
import com.itplamen.digitalwallet.transfer.mapper.TransferOutboxMapper;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import io.r2dbc.postgresql.codec.Json;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TransferEventOutboxService {

    private final ObjectMapper objectMapper;
    private final OutboxMessageRepository outboxMessageRepository;
    private final TransferOutboxMapper transferOutboxMapper;

    public Mono<Void> saveInitiated(Transfer transfer) {
        OutboxMessage outboxMessage = transferOutboxMapper.toTransferRequestedMessage(transfer);
        return outboxMessageRepository.save(outboxMessage).then();
    }

    public Mono<Void> saveCompleted(Transfer transfer) {
        return saveTransferEvent(transfer, TransferEventType.TRANSFER_COMPLETED);
    }

    public Mono<Void> saveFailed(Transfer transfer, String reason) {
        try {
            String payload = objectMapper.writeValueAsString(new TransferFailedEvent(
                    transfer.getId(),
                    transfer.getSourceAccountId(),
                    transfer.getTargetAccountId(),
                    transfer.getAmount(),
                    transfer.getCurrency(),
                    reason));
            OutboxMessage outboxMessage = OutboxMessage.builder()
                    .aggregateType("Transfer")
                    .aggregateId(transfer.getId().toString())
                    .eventType(TransferEventType.TRANSFER_FAILED.getEventType())
                    .payload(Json.of(payload))
                    .createdAt(Instant.now())
                    .build();
            return outboxMessageRepository.save(outboxMessage).then();
        } catch (JacksonException error) {
            return Mono.error(new IllegalStateException(
                    "Failed to serialize " + TransferEventType.TRANSFER_FAILED.getEventType() + " event for transfer " + transfer.getId(), error));
        }
    }

    private Mono<Void> saveTransferEvent(Transfer transfer, TransferEventType eventType) {
        try {
            String payload = objectMapper.writeValueAsString(new TransferCompletedEvent(
                    transfer.getId(),
                    transfer.getSourceAccountId(),
                    transfer.getTargetAccountId(),
                    transfer.getAmount(),
                    transfer.getCurrency()));
            OutboxMessage outboxMessage = OutboxMessage.builder()
                    .aggregateType("Transfer")
                    .aggregateId(transfer.getId().toString())
                    .eventType(eventType.getEventType())
                    .payload(Json.of(payload))
                    .createdAt(Instant.now())
                    .build();

            return outboxMessageRepository.save(outboxMessage).then();
        } catch (JacksonException error) {
            return Mono.error(new IllegalStateException("Failed to serialize " + eventType.getEventType() + " event for transfer " + transfer.getId(), error));
        }
    }


    public record TransferCompletedEvent(
            UUID transferId,
            UUID sourceAccountId,
            UUID targetAccountId,
            java.math.BigDecimal amount,
            String currency) { }

    public record TransferFailedEvent(
            UUID transferId,
            UUID sourceAccountId,
            UUID targetAccountId,
            java.math.BigDecimal amount,
            String currency,
            String reason) { }
}
