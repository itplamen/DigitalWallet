package com.itplamen.digitalwallet.wallet.service;

import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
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

    public Mono<Void> save(UUID aggregateId, WalletEventType eventType, Object eventPayload, Instant createdAt) {
        return outboxMessageWriter.save(AGGREGATE_TYPE, aggregateId, eventType.getEventType(), eventPayload, createdAt);
    }
}
