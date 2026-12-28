package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.queryservice.event.TransferCompletedEvent;
import com.itplamen.digitalwallet.queryservice.mapper.OperationStatusMapper;
import com.itplamen.digitalwallet.queryservice.repository.OperationStatusRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TransferCompletedConsumerService {

    private static final String CONSUMER = "query-transfer-completed";

    private final InboxMessageProcessor inboxMessageProcessor;
    private final OperationStatusRepository operationStatusRepository;
    private final OperationStatusMapper operationStatusMapper;

    public Mono<Void> handle(UUID eventId, TransferCompletedEvent event) {
        return inboxMessageProcessor.process(eventId, CONSUMER, () ->
                        operationStatusRepository.save(operationStatusMapper.toCompletedTransfer(event, Instant.now())))
                .then();
    }
}
