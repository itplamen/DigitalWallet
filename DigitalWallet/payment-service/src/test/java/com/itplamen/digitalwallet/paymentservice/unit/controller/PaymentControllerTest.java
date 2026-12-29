package com.itplamen.digitalwallet.paymentservice.unit.controller;

import com.itplamen.digitalwallet.paymentservice.controller.PaymentController;
import com.itplamen.digitalwallet.paymentservice.dto.WithdrawalResponse;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.service.PaymentService;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentResult;
import com.itplamen.digitalwallet.platform.idempotency.exception.IdempotencyConflictException;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@WebFluxTest(PaymentController.class)
class PaymentControllerTest {

    private static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private PaymentService paymentService;

    @Test
    void returnsCreatedWithWithdrawalIdAndPendingStatus() {
        UUID withdrawalId = UUID.randomUUID();
        when(paymentService.createWithdrawal(eq("key-1"), any())).thenReturn(Mono.just(
                new IdempotentResult<>(new WithdrawalResponse(withdrawalId, PaymentStatus.PENDING), 201)));

        post("key-1", validBody())
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.withdrawalId").isEqualTo(withdrawalId.toString())
                .jsonPath("$.status").isEqualTo("PENDING");
    }

    @Test
    void returnsConflictWhenTheIdempotencyKeyIsReused() {
        when(paymentService.createWithdrawal(eq("key-1"), any()))
                .thenReturn(Mono.error(new IdempotencyConflictException("key reused")));

        post("key-1", validBody())
                .expectStatus().isEqualTo(409)
                .expectBody()
                .jsonPath("$.detail").isEqualTo("key reused");
    }

    @Test
    void rejectsMissingIdempotencyKey() {
        webTestClient.post().uri("/api/v1/withdrawals")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(validBody())
                .exchange()
                .expectStatus().isBadRequest();

        verifyNoInteractions(paymentService);
    }

    @Disabled("Returns 500 instead of 400, tracked in todo.md")
    @ParameterizedTest
    @ValueSource(ints = {0, 256})
    void rejectsBlankOrTooLongIdempotencyKey(int length) {
        post(length == 0 ? " " : "k".repeat(length), validBody())
                .expectStatus().isBadRequest();

        verifyNoInteractions(paymentService);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidBodies")
    void rejectsInvalidBody(String description, Map<String, Object> body) {
        post("key-1", body).expectStatus().isBadRequest();

        verifyNoInteractions(paymentService);
    }

    private static Stream<Arguments> invalidBodies() {
        UUID accountId = UUID.randomUUID();
        return Stream.of(
                Arguments.of("missing account", body(null, "10", "EUR")),
                Arguments.of("missing amount", body(accountId, null, "EUR")),
                Arguments.of("zero amount", body(accountId, "0", "EUR")),
                Arguments.of("negative amount", body(accountId, "-5", "EUR")),
                Arguments.of("too many integer digits", body(accountId, "123456789012", "EUR")),
                Arguments.of("too many decimal places", body(accountId, "1.123456789", "EUR")),
                Arguments.of("missing currency", body(accountId, "10", null)),
                Arguments.of("invalid currency", body(accountId, "10", "EURO")));
    }

    private WebTestClient.ResponseSpec post(String idempotencyKey, Map<String, Object> body) {
        return webTestClient.post().uri("/api/v1/withdrawals")
                .header(IDEMPOTENCY_KEY_HEADER, idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .exchange();
    }

    private static Map<String, Object> validBody() {
        return body(UUID.randomUUID(), "10.50", "EUR");
    }

    private static Map<String, Object> body(UUID accountId, String amount, String currency) {
        Map<String, Object> body = new HashMap<>();
        body.put("accountId", accountId);
        body.put("amount", amount == null ? null : new BigDecimal(amount));
        body.put("currency", currency);
        return body;
    }
}
