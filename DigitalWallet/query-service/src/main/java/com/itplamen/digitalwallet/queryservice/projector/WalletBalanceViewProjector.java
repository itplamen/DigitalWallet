package com.itplamen.digitalwallet.queryservice.projector;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.entity.WalletBalanceView;
import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Instant;

@Component
@RequiredArgsConstructor
public class WalletBalanceViewProjector {

    private final ReactiveMongoTemplate mongoTemplate;

    public Mono<Void> apply(WalletMovementEvent event, Instant now) {
        return insertIfAbsent(event, now)
                .filter(inserted -> !inserted)
                .flatMap(inserted -> advance(event, now));
    }

    private Mono<Boolean> insertIfAbsent(WalletMovementEvent event, Instant now) {
        Update update = new Update()
                .setOnInsert("account_id", event.accountId())
                .setOnInsert("currency", event.currency())
                .setOnInsert("balance", event.balanceAfter())
                .setOnInsert("reserved_balance", BigDecimal.ZERO)
                .setOnInsert("last_event_version", event.walletVersion())
                .setOnInsert("updated_at", now);

        return mongoTemplate.upsert(byWallet(event), update, WalletBalanceView.class)
                .map(result -> result.getUpsertedId() != null);
    }

    private Mono<Void> advance(WalletMovementEvent event, Instant now) {
        Query newerThanProjected = byWallet(event)
                .addCriteria(Criteria.where("last_event_version").lt(event.walletVersion()));
        Update update = new Update()
                .set("balance", event.balanceAfter())
                .set("last_event_version", event.walletVersion())
                .set("updated_at", now);

        return mongoTemplate.updateFirst(newerThanProjected, update, WalletBalanceView.class).then();
    }

    private Query byWallet(WalletMovementEvent event) {
        return Query.query(Criteria.where("_id").is(event.walletId()));
    }
}
