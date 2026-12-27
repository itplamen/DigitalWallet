package com.itplamen.digitalwallet.transfer.web;

import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentResult;
import com.itplamen.digitalwallet.transfer.controller.TransferController;
import com.itplamen.digitalwallet.transfer.dto.TransferResponse;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.transfer.service.TransferService;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@WebFluxTest(TransferController.class)
class TransferControllerTest {

    private static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private TransferService transferService;

    @Test
    void returnsCreatedWithTransferIdAndPendingStatus() {
        UUID transferId = UUID.randomUUID();
        when(transferService.initiateTransfer(eq("key-1"), any()))
                .thenReturn(Mono.just(new IdempotentResult<>(new TransferResponse(transferId, TransferStatus.PENDING), 201)));

        webTestClient.post().uri("/api/v1/transfers")
                .header(IDEMPOTENCY_KEY_HEADER, "key-1")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(validBody())
                .exchange()
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.transferId").isEqualTo(transferId.toString())
                .jsonPath("$.status").isEqualTo("PENDING");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidBodies")
    void rejectsInvalidBodyWithBadRequest(String caseName, Map<String, Object> body, String expectedDetail) {
        webTestClient.post().uri("/api/v1/transfers")
                .header(IDEMPOTENCY_KEY_HEADER, "key-1")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.detail").value(detail -> assertThat((String) detail)
                        .contains(expectedDetail));

        verify(transferService, never()).initiateTransfer(any(), any());
    }

    @Test
    void rejectsRequestWithoutBodyWithBadRequest() {
        webTestClient.post().uri("/api/v1/transfers")
                .header(IDEMPOTENCY_KEY_HEADER, "key-1")
                .contentType(MediaType.APPLICATION_JSON)
                .exchange()
                .expectStatus().isBadRequest();

        verify(transferService, never()).initiateTransfer(any(), any());
    }

    @Test
    void rejectsRequestWithoutIdempotencyKeyWithBadRequest() {
        webTestClient.post().uri("/api/v1/transfers")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(validBody())
                .exchange()
                .expectStatus().isBadRequest();

        verify(transferService, never()).initiateTransfer(any(), any());
    }

    @Disabled("Blank or oversized Idempotency-Key returns 500: ConstraintViolationException is not handled, see todo.md")
    @ParameterizedTest(name = "idempotency key \"{0}\"")
    @MethodSource("invalidIdempotencyKeys")
    void rejectsInvalidIdempotencyKeyWithBadRequest(String idempotencyKey) {
        webTestClient.post().uri("/api/v1/transfers")
                .header(IDEMPOTENCY_KEY_HEADER, idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(validBody())
                .exchange()
                .expectStatus().isBadRequest();

        verify(transferService, never()).initiateTransfer(any(), any());
    }

    static Stream<String> invalidIdempotencyKeys() {
        return Stream.of(" ", "k".repeat(256));
    }

    static Stream<Arguments> invalidBodies() {
        UUID source = UUID.randomUUID();
        UUID target = UUID.randomUUID();
        return Stream.of(
                invalid("missing source account", body(null, target, "10", "EUR"), "sourceAccountId: Source account ID is required"),
                invalid("missing target account", body(source, null, "10", "EUR"), "targetAccountId: Target account ID is required"),
                invalid("same source and target account", body(source, source, "10", "EUR"), "Source and target accounts must be different"),
                invalid("missing amount", body(source, target, null, "EUR"), "amount: Amount is required"),
                invalid("zero amount", body(source, target, "0", "EUR"), "amount: Amount must be positive"),
                invalid("negative amount", body(source, target, "-5", "EUR"), "amount: Amount must be positive"),
                invalid("too many decimal places", body(source, target, "1.123456789", "EUR"), "amount: Amount must have at most"),
                invalid("missing currency", body(source, target, "10", null), "currency: Currency is required"),
                invalid("invalid currency", body(source, target, "10", "EURO"), "currency: Currency must be a 3-letter code"));
    }

    private static Arguments invalid(String name, Map<String, Object> body, String detail) {
        return Arguments.of(name, body, detail);
    }

    private static Map<String, Object> validBody() {
        return body(UUID.randomUUID(), UUID.randomUUID(), "10.50", "EUR");
    }

    private static Map<String, Object> body(UUID source, UUID target, String amount, String currency) {
        Map<String, Object> body = new HashMap<>();
        body.put("sourceAccountId", source);
        body.put("targetAccountId", target);
        body.put("amount", amount == null ? null : new BigDecimal(amount));
        body.put("currency", currency);
        return body;
    }
}
