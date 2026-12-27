package com.itplamen.digitalwallet.platform.idempotency.dto;

import reactor.core.publisher.Mono;

import java.util.function.Supplier;

public record IdempotentOperation<T extends IdempotentRequest, R>(
        T request,
        int responseStatus,
        Class<R> responseType,
        Supplier<Mono<IdempotentOutcome<R>>> action) { }
