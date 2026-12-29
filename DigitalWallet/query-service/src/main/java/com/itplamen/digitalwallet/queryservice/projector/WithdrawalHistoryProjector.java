package com.itplamen.digitalwallet.queryservice.projector;

import com.itplamen.digitalwallet.contracts.wallet.WalletFundsEvent;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;
import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
public class WithdrawalHistoryProjector {

    private final ReactiveMongoTemplate mongoTemplate;

    public Mono<Void> reserved(WalletFundsEvent event) {
        return upsert(event, newWithdrawal(event).setOnInsert("status", TransactionState.PENDING.name()));
    }

    public Mono<Void> captured(WalletFundsEvent event) {
        return upsert(event, newWithdrawal(event).set("status", TransactionState.COMPLETED.name()));
    }

    public Mono<Void> released(WalletFundsEvent event) {
        return upsert(event, newWithdrawal(event).set("status", TransactionState.FAILED.name()));
    }

    private Update newWithdrawal(WalletFundsEvent event) {
        return new Update()
                .setOnInsert("account_id", event.accountId())
                .setOnInsert("wallet_id", event.walletId())
                .setOnInsert("type", TransactionType.WITHDRAWAL.name())
                .setOnInsert("amount", event.amount())
                .setOnInsert("currency", event.currency())
                .setOnInsert("reference_id", event.paymentId())
                .min("occurred_at", event.occurredAt());
    }

    private Mono<Void> upsert(WalletFundsEvent event, Update update) {
        Query byPayment = Query.query(Criteria.where("_id").is(event.paymentId()));
        return mongoTemplate.upsert(byPayment, update, TransactionHistory.class).then();
    }
}
