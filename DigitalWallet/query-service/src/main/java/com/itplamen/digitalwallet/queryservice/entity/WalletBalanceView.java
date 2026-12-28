package com.itplamen.digitalwallet.queryservice.entity;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Getter
@Builder
@AllArgsConstructor
@Document("wallet_balance_view")
public class WalletBalanceView {

    @Id
    private final UUID id;

    @Indexed
    @Field("account_id")
    private final UUID accountId;

    @Field("currency")
    private final String currency;

    @Field("balance")
    private final BigDecimal balance;

    @Field("reserved_balance")
    private final BigDecimal reservedBalance;

    @Field("last_event_version")
    private final long lastEventVersion;

    @Field("updated_at")
    private final Instant updatedAt;
}
