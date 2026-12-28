package com.itplamen.digitalwallet.queryservice.entity;

import lombok.AllArgsConstructor;
import lombok.Getter;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

import java.time.Instant;

@Getter
@AllArgsConstructor
@Document("inbox_messages")
public class InboxMessage {

    @Id
    private final InboxMessageId id;

    @Field("processed_at")
    private final Instant processedAt;
}
