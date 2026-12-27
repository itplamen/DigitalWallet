package com.itplamen.digitalwallet.platform.idempotency.dto;

public record IdempotentResult<R>(R response, int responseStatus) { }
