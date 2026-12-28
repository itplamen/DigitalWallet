package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.queryservice.entity.InboxMessage;
import com.itplamen.digitalwallet.queryservice.entity.InboxMessageId;
import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;

@Component
@RequiredArgsConstructor
public class InboxMessageProcessor {

    private final ReactiveMongoTemplate mongoTemplate;
    private final TransactionalOperator transactionalOperator;

    public <T> Mono<T> process(UUID eventId, String consumer, Supplier<Mono<T>> operation) {
        return firstDelivery(eventId, consumer)
                .filter(Boolean::booleanValue)
                .flatMap(firstDelivery -> Mono.defer(operation))
                .as(transactionalOperator::transactional);
    }

    private Mono<Boolean> firstDelivery(UUID eventId, String consumer) {
        Query byId = Query.query(Criteria.where("_id").is(new InboxMessageId(eventId, consumer)));
        Update markProcessed = new Update().setOnInsert("processed_at", Instant.now());

        return mongoTemplate.upsert(byId, markProcessed, InboxMessage.class)
                .map(result -> result.getUpsertedId() != null);
    }
}
