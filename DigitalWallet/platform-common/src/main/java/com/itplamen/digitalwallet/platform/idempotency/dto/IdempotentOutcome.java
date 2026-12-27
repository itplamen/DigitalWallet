package com.itplamen.digitalwallet.platform.idempotency.dto;

import java.util.UUID;

public record IdempotentOutcome<R>(UUID resourceId, R response) { }
