package com.itplamen.digitalwallet.wallet.service;

import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Component
@RequiredArgsConstructor
public class WalletOutboxService {

    private static final String AGGREGATE_TYPE = "Wallet";

    private final OutboxMessageWriter outboxMessageWriter;

    public Mono<Void> save(UUID aggregateId, String eventType, Object eventPayload, Instant createdAt) {
        return outboxMessageWriter.save(AGGREGATE_TYPE, aggregateId, eventType, eventPayload, createdAt);
    }
}
