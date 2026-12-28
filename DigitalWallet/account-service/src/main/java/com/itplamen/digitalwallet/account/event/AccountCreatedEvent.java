package com.itplamen.digitalwallet.account.event;

import java.util.UUID;

public record AccountCreatedEvent(UUID accountId, String email, String name) { }
