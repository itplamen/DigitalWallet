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
@Document("operation_status")
public class OperationStatus {

    @Id
    private final UUID id;

    @Field("kind")
    private final OperationKind kind;

    @Field("status")
    private final OperationState status;

    @Field("failure_reason")
    private final String failureReason;

    @Field("amount")
    private final BigDecimal amount;

    @Field("currency")
    private final String currency;

    @Indexed
    @Field("source_account_id")
    private final UUID sourceAccountId;

    @Indexed
    @Field("target_account_id")
    private final UUID targetAccountId;

    @Field("created_at")
    private final Instant createdAt;

    @Field("updated_at")
    private final Instant updatedAt;
}
