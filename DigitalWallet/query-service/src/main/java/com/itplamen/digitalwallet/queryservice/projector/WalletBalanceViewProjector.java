package com.itplamen.digitalwallet.queryservice.projector;

import com.itplamen.digitalwallet.contracts.wallet.WalletFundsEvent;
import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.entity.WalletBalanceView;
import lombok.RequiredArgsConstructor;
import org.bson.types.Decimal128;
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
public class WalletBalanceViewProjector {

    private final ReactiveMongoTemplate mongoTemplate;

    public Mono<Void> apply(WalletMovementEvent event, Instant now) {
        return project(new BalanceSnapshot(
                event.walletId(), event.accountId(), event.currency(), event.balanceAfter(), event.walletVersion()), now);
    }

    public Mono<Void> applyFunds(WalletFundsEvent event, BigDecimal reservedDelta, Instant now) {
        BalanceSnapshot snapshot = new BalanceSnapshot(
                event.walletId(), event.accountId(), event.currency(), event.balanceAfter(), event.walletVersion());

        return project(snapshot, now)
                .then(Mono.defer(() -> adjustReserved(event.walletId(), reservedDelta, now)));
    }

    private Mono<Void> project(BalanceSnapshot snapshot, Instant now) {
        return insertIfAbsent(snapshot, now)
                .filter(inserted -> !inserted)
                .flatMap(inserted -> advance(snapshot, now));
    }

    private Mono<Boolean> insertIfAbsent(BalanceSnapshot snapshot, Instant now) {
        Update update = new Update()
                .setOnInsert("account_id", snapshot.accountId())
                .setOnInsert("currency", snapshot.currency())
                .setOnInsert("balance", snapshot.balance())
                .setOnInsert("reserved_balance", BigDecimal.ZERO)
                .setOnInsert("last_event_version", snapshot.version())
                .setOnInsert("updated_at", now);

        return mongoTemplate.upsert(byWallet(snapshot.walletId()), update, WalletBalanceView.class)
                .map(result -> result.getUpsertedId() != null);
    }

    private Mono<Void> advance(BalanceSnapshot snapshot, Instant now) {
        Query newerThanProjected = byWallet(snapshot.walletId())
                .addCriteria(Criteria.where("last_event_version").lt(snapshot.version()));
        Update update = new Update()
                .set("balance", snapshot.balance())
                .set("last_event_version", snapshot.version())
                .set("updated_at", now);

        return mongoTemplate.updateFirst(newerThanProjected, update, WalletBalanceView.class).then();
    }

    private Mono<Void> adjustReserved(UUID walletId, BigDecimal delta, Instant now) {
        Update update = new Update()
                .inc("reserved_balance", new Decimal128(delta))
                .set("updated_at", now);

        return mongoTemplate.updateFirst(byWallet(walletId), update, WalletBalanceView.class).then();
    }

    private Query byWallet(UUID walletId) {
        return Query.query(Criteria.where("_id").is(walletId));
    }

    private record BalanceSnapshot(UUID walletId, UUID accountId, String currency, BigDecimal balance, long version) { }
}
