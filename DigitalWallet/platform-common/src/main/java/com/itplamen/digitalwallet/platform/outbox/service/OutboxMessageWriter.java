package com.itplamen.digitalwallet.platform.outbox.service;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import io.r2dbc.postgresql.codec.Json;
import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;

@RequiredArgsConstructor
public class OutboxMessageWriter {

    private final ObjectMapper objectMapper;
    private final OutboxMessageRepository outboxMessageRepository;

    public Mono<Void> save(String aggregateType, UUID aggregateId, String eventType, Object payload) {
        return save(aggregateType, aggregateId, eventType, payload, Instant.now());
    }

    public Mono<Void> save(String aggregateType, UUID aggregateId, String eventType, Object payload, Instant createdAt) {
        return Mono.fromCallable(() -> Json.of(objectMapper.writeValueAsString(payload)))
                .onErrorMap(JacksonException.class, error -> new IllegalStateException(
                        "Failed to serialize " + eventType + " event for aggregate " + aggregateId, error))
                .map(jsonPayload -> OutboxMessage.builder()
                        .aggregateType(aggregateType)
                        .aggregateId(aggregateId.toString())
                        .eventType(eventType)
                        .payload(jsonPayload)
                        .createdAt(createdAt)
                        .build())
                .flatMap(outboxMessageRepository::save)
                .then();
    }
}
