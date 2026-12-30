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
        return upsert(transferId, pending(newTransfer(sourceAccountId, targetAccountId, amount, currency, now), now));
    }

    public Mono<Void> completed(UUID transferId, UUID sourceAccountId, UUID targetAccountId, BigDecimal amount, String currency, Instant now) {
        return upsert(transferId, succeeded(newTransfer(sourceAccountId, targetAccountId, amount, currency, now), now));
    }

    public Mono<Void> failed(UUID transferId, UUID sourceAccountId, UUID targetAccountId, BigDecimal amount, String currency, String reason, Instant now) {
        return upsert(transferId, rejected(newTransfer(sourceAccountId, targetAccountId, amount, currency, now), reason, now));
    }

    public Mono<Void> depositRequested(UUID paymentId, UUID accountId, BigDecimal amount, String currency, Instant now) {
        return upsert(paymentId, pending(newDeposit(accountId, amount, currency, now), now));
    }

    public Mono<Void> depositCompleted(UUID paymentId, UUID accountId, BigDecimal amount, String currency, Instant now) {
        return upsert(paymentId, succeeded(newDeposit(accountId, amount, currency, now), now));
    }

    public Mono<Void> depositFailed(UUID paymentId, UUID accountId, BigDecimal amount, String currency, String reason, Instant now) {
        return upsert(paymentId, rejected(newDeposit(accountId, amount, currency, now), reason, now));
    }

    public Mono<Void> withdrawalRequested(UUID paymentId, UUID accountId, BigDecimal amount, String currency, Instant now) {
        return upsert(paymentId, pending(newWithdrawal(accountId, amount, currency, now), now));
    }

    public Mono<Void> withdrawalCompleted(UUID paymentId, UUID accountId, BigDecimal amount, String currency, Instant now) {
        return upsert(paymentId, succeeded(newWithdrawal(accountId, amount, currency, now), now));
    }

    public Mono<Void> withdrawalFailed(UUID paymentId, UUID accountId, BigDecimal amount, String currency, String reason, Instant now) {
        return upsert(paymentId, rejected(newWithdrawal(accountId, amount, currency, now), reason, now));
    }

    private Update newTransfer(UUID sourceAccountId, UUID targetAccountId, BigDecimal amount, String currency, Instant now) {
        return newOperation(OperationKind.TRANSFER, sourceAccountId, amount, currency, now)
                .setOnInsert("target_account_id", targetAccountId);
    }

    private Update newDeposit(UUID accountId, BigDecimal amount, String currency, Instant now) {
        return newOperation(OperationKind.DEPOSIT, accountId, amount, currency, now);
    }

    private Update newWithdrawal(UUID accountId, BigDecimal amount, String currency, Instant now) {
        return newOperation(OperationKind.WITHDRAWAL, accountId, amount, currency, now);
    }

    private Update newOperation(OperationKind kind, UUID sourceAccountId, BigDecimal amount, String currency, Instant now) {
        return new Update()
                .setOnInsert("kind", kind.name())
                .setOnInsert("amount", amount)
                .setOnInsert("currency", currency)
                .setOnInsert("source_account_id", sourceAccountId)
                .setOnInsert("created_at", now);
    }

    private Update pending(Update update, Instant now) {
        return update.setOnInsert("status", OperationState.PENDING.name())
                .setOnInsert("updated_at", now);
    }

    private Update succeeded(Update update, Instant now) {
        return update.set("status", OperationState.COMPLETED.name())
                .set("updated_at", now);
    }

    private Update rejected(Update update, String reason, Instant now) {
        return update.set("status", OperationState.FAILED.name())
                .set("failure_reason", reason)
                .set("updated_at", now);
    }

    private Mono<Void> upsert(UUID operationId, Update update) {
        Query byId = Query.query(Criteria.where("_id").is(operationId));
        return mongoTemplate.upsert(byId, update, OperationStatus.class).then();
    }
}
