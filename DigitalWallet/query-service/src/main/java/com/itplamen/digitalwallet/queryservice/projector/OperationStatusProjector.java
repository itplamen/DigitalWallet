package com.itplamen.digitalwallet.queryservice.projector;

import com.itplamen.digitalwallet.queryservice.entity.OperationKind;
import com.itplamen.digitalwallet.queryservice.entity.OperationState;
import com.itplamen.digitalwallet.queryservice.entity.OperationStatus;
import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Component
@RequiredArgsConstructor
public class OperationStatusProjector {

    private final ReactiveMongoTemplate mongoTemplate;

    public Mono<Void> requested(UUID transferId, UUID sourceAccountId, UUID targetAccountId, BigDecimal amount, String currency, Instant now) {
        Update update = newTransfer(sourceAccountId, targetAccountId, amount, currency, now)
                .setOnInsert("status", OperationState.PENDING.name())
                .setOnInsert("updated_at", now);

        return upsert(transferId, update);
    }

    public Mono<Void> completed(UUID transferId, UUID sourceAccountId, UUID targetAccountId, BigDecimal amount, String currency, Instant now) {
        Update update = newTransfer(sourceAccountId, targetAccountId, amount, currency, now)
                .set("status", OperationState.COMPLETED.name())
                .set("updated_at", now);

        return upsert(transferId, update);
    }

    public Mono<Void> failed(UUID transferId, UUID sourceAccountId, UUID targetAccountId, BigDecimal amount, String currency, String reason, Instant now) {
        Update update = newTransfer(sourceAccountId, targetAccountId, amount, currency, now)
                .set("status", OperationState.FAILED.name())
                .set("failure_reason", reason)
                .set("updated_at", now);

        return upsert(transferId, update);
    }

    private Update newTransfer(UUID sourceAccountId, UUID targetAccountId, BigDecimal amount, String currency, Instant now) {
        return new Update()
                .setOnInsert("kind", OperationKind.TRANSFER.name())
                .setOnInsert("amount", amount)
                .setOnInsert("currency", currency)
                .setOnInsert("source_account_id", sourceAccountId)
                .setOnInsert("target_account_id", targetAccountId)
                .setOnInsert("created_at", now);
    }

    private Mono<Void> upsert(UUID transferId, Update update) {
        Query byId = Query.query(Criteria.where("_id").is(transferId));
        return mongoTemplate.upsert(byId, update, OperationStatus.class).then();
    }
}
