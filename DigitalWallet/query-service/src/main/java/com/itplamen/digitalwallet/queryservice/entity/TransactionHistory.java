package com.itplamen.digitalwallet.queryservice.entity;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Getter
@Builder
@AllArgsConstructor
@Document("transaction_history")
@CompoundIndex(name = "account_id_occurred_at", def = "{'account_id': 1, 'occurred_at': -1}")
public class TransactionHistory {

    @Id
    private final UUID id;

    @Field("account_id")
    private final UUID accountId;

    @Field("wallet_id")
    private final UUID walletId;

    @Field("type")
    private final TransactionType type;

    @Field("amount")
    private final BigDecimal amount;

    @Field("currency")
    private final String currency;

    @Field("status")
    private final TransactionState status;

    @Field("counterparty_account_id")
    private final UUID counterpartyAccountId;

    @Field("reference_id")
    private final UUID referenceId;

    @Field("occurred_at")
    private final Instant occurredAt;
}
