package com.itplamen.digitalwallet.platform.idempotency.service;

import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOperation;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentRequest;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentResult;
import com.itplamen.digitalwallet.platform.idempotency.entity.IdempotencyKey;
import com.itplamen.digitalwallet.platform.idempotency.exception.IdempotencyConflictException;
import com.itplamen.digitalwallet.platform.idempotency.repository.IdempotencyKeyRepository;
import io.r2dbc.postgresql.codec.Json;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;

@RequiredArgsConstructor
public class IdempotentExecutor {

    private static final Duration KEY_TTL = Duration.ofHours(24);

    private final ObjectMapper objectMapper;
    private final TransactionalOperator transactionalOperator;
    private final IdempotencyKeyRepository idempotencyKeyRepository;

    public <T extends IdempotentRequest, R> Mono<IdempotentResult<R>> execute(
            String idempotencyKey, IdempotentOperation<T, R> operation) {
        String normalizedKey = idempotencyKey.strip();
        String requestHash = hash(operation);

        return idempotencyKeyRepository.findById(normalizedKey)
                .flatMap(existing -> existing.getExpiresAt().isBefore(Instant.now())
                        ? idempotencyKeyRepository.deleteById(normalizedKey).then(Mono.<IdempotentResult<R>>empty())
                        : resolve(existing, requestHash, operation))
                .switchIfEmpty(Mono.defer(() -> perform(normalizedKey, requestHash, operation)))
                .as(transactionalOperator::transactional)
                .onErrorResume(DuplicateKeyException.class, error ->
                        idempotencyKeyRepository.findById(normalizedKey)
                                .flatMap(existing -> resolve(existing, requestHash, operation))
                                .switchIfEmpty(Mono.error(error)));
    }

    private <R> Mono<IdempotentResult<R>> resolve(IdempotencyKey key, String requestHash, IdempotentOperation<?, R> operation) {
        if (!key.getRequestHash().equals(requestHash)) {
            return Mono.error(new IdempotencyConflictException("Idempotency key was already used for a different request"));
        }

        if (key.getResponseBody() == null || key.getResponseStatus() == null) {
            return Mono.error(new IdempotencyConflictException("Request with this idempotency key is still in progress"));
        }

        return Mono.fromCallable(() -> objectMapper.readValue(key.getResponseBody().asString(), operation.responseType()))
                .onErrorMap(JacksonException.class, error -> new IllegalStateException(
                        "Failed to read stored idempotent response", error))
                .map(response -> new IdempotentResult<>(response, key.getResponseStatus()));
    }

    private <R> Mono<IdempotentResult<R>> perform(String idempotencyKey, String requestHash, IdempotentOperation<?, R> operation) {
        Instant now = Instant.now();
        return operation.action().get()
                .flatMap(outcome -> Mono.fromCallable(() -> Json.of(objectMapper.writeValueAsString(outcome.response())))
                        .flatMap(responseBody -> idempotencyKeyRepository.create(
                                idempotencyKey,
                                requestHash,
                                operation.responseStatus(),
                                responseBody,
                                outcome.resourceId(),
                                now,
                                now.plus(KEY_TTL)))
                        .flatMap(inserted -> inserted == 1
                                ? Mono.just(new IdempotentResult<>(outcome.response(), operation.responseStatus()))
                                : Mono.<IdempotentResult<R>>error(new IllegalStateException("Could not create idempotency record"))))
                .onErrorMap(JacksonException.class, error -> new IllegalStateException("Failed to serialize idempotent response", error));
    }

    private String hash(IdempotentOperation<?, ?> operation) {
        try {
            String normalizedBody = operation.responseType().getName() + ":" + objectMapper.writeValueAsString(operation.request());
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(normalizedBody.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException | JacksonException error) {
            throw new IllegalStateException("Could not hash request body", error);
        }
    }
}
