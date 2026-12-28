package com.itplamen.digitalwallet.queryservice.entity;

import java.util.UUID;

public record InboxMessageId(UUID eventId, String consumer) { }
