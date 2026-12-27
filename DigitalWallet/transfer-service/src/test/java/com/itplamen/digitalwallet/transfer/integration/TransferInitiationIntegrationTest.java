package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.transfer.TestcontainersConfiguration;
import com.itplamen.digitalwallet.transfer.dto.TransferResponse;
import com.itplamen.digitalwallet.transfer.entity.AuditLog;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.transfer.repository.AuditLogRepository;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.transfer.repository.TransferRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@AutoConfigureWebTestClient
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TransferInitiationIntegrationTest {

    private static final String TRANSFERS_URI = "/api/v1/transfers";
    private static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

    @Autowired
    private WebTestClient webTestClient;
    @Autowired
    private TransferRepository transferRepository;
    @Autowired
    private AuditLogRepository auditLogRepository;
    @Autowired
    private OutboxMessageRepository outboxMessageRepository;
    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void createsPendingTransferAndReturnsCreated() {
        UUID source = UUID.randomUUID();
        UUID target = UUID.randomUUID();

        TransferResponse response = createTransfer(body(source, target, "10.50", "EUR"));

        assertThat(response.status()).isEqualTo(TransferStatus.PENDING);
        Transfer transfer = transferRepository.findById(response.transferId()).block();
        assertThat(transfer).isNotNull();
        assertThat(transfer.getSourceAccountId()).isEqualTo(source);
        assertThat(transfer.getTargetAccountId()).isEqualTo(target);
        assertThat(transfer.getAmount()).isEqualByComparingTo("10.50");
        assertThat(transfer.getCurrency()).isEqualTo("EUR");
        assertThat(transfer.getStatus()).isEqualTo(TransferStatus.PENDING);
        assertThat(transfer.getCreatedAt()).isNotNull();
    }

    @Test
    void normalizesAmountAndCurrencyBeforeStoringTransfer() {
        TransferResponse response = createTransfer(body(UUID.randomUUID(), UUID.randomUUID(), "10.500", "eur"));

        Transfer transfer = transferRepository.findById(response.transferId()).block();
        assertThat(transfer.getAmount()).isEqualByComparingTo("10.5");
        assertThat(transfer.getCurrency()).isEqualTo("EUR");
    }

    @Test
    void recordsAuditLogForTheInitiatedTransfer() {
        TransferResponse response = createTransfer(body(UUID.randomUUID(), UUID.randomUUID(), "10", "EUR"));

        List<AuditLog> auditLogs = auditLogRepository.findByTransferId(response.transferId()).collectList().block();

        assertThat(auditLogs).hasSize(1);
        AuditLog auditLog = auditLogs.getFirst();
        assertThat(auditLog.getFromStatus()).isNull();
        assertThat(auditLog.getToStatus()).isEqualTo(TransferStatus.PENDING);
        assertThat(auditLog.getReason()).isEqualTo("Transfer initiated");
        assertThat(auditLog.getCreatedAt()).isNotNull();
    }

    @Test
    void recordsTransferRequestedEventInOutbox() {
        UUID source = UUID.randomUUID();
        UUID target = UUID.randomUUID();
        TransferResponse response = createTransfer(body(source, target, "10.50", "EUR"));

        List<OutboxMessage> messages = outboxMessagesFor(response.transferId());

        assertThat(messages).hasSize(1);
        OutboxMessage message = messages.getFirst();
        assertThat(message.getAggregateType()).isEqualTo("Transfer");
        assertThat(message.getEventType()).isEqualTo("TransferRequested");
        assertThat(message.getCreatedAt()).isNotNull();
        JsonNode payload = objectMapper.readTree(message.getPayload().asString());
        assertThat(payload.get("id").asString()).isEqualTo(response.transferId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(source.toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(target.toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("10.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(payload.get("status").asString()).isEqualTo("PENDING");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidBodies")
    void rejectsInvalidBodyAndPersistsNothing(String caseName, Map<String, Object> body, String expectedDetail) {
        long transfersBefore = transferRepository.count().block();
        long auditLogsBefore = auditLogRepository.count().block();
        long outboxBefore = outboxMessageRepository.count().block();

        postTransfer(uniqueKey(), body)
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.detail").value(detail -> assertThat((String) detail).contains(expectedDetail));

        assertThat(transferRepository.count().block()).isEqualTo(transfersBefore);
        assertThat(auditLogRepository.count().block()).isEqualTo(auditLogsBefore);
        assertThat(outboxMessageRepository.count().block()).isEqualTo(outboxBefore);
    }

    @Test
    void rejectsRequestWithoutIdempotencyKeyAndPersistsNothing() {
        long transfersBefore = transferRepository.count().block();

        webTestClient.post().uri(TRANSFERS_URI)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body(UUID.randomUUID(), UUID.randomUUID(), "10", "EUR"))
                .exchange()
                .expectStatus().isBadRequest();

        assertThat(transferRepository.count().block()).isEqualTo(transfersBefore);
    }

    static Stream<Arguments> invalidBodies() {
        UUID source = UUID.randomUUID();
        UUID target = UUID.randomUUID();
        return Stream.of(
                Arguments.of("missing source account", body(null, target, "10", "EUR"), "sourceAccountId: Source account ID is required"),
                Arguments.of("missing target account", body(source, null, "10", "EUR"), "targetAccountId: Target account ID is required"),
                Arguments.of("same source and target account", body(source, source, "10", "EUR"), "Source and target accounts must be different"),
                Arguments.of("missing amount", body(source, target, null, "EUR"), "amount: Amount is required"),
                Arguments.of("zero amount", body(source, target, "0", "EUR"), "amount: Amount must be positive"),
                Arguments.of("negative amount", body(source, target, "-5", "EUR"), "amount: Amount must be positive"),
                Arguments.of("too many integer digits", body(source, target, "123456789012", "EUR"), "amount: Amount must have at most"),
                Arguments.of("too many decimal places", body(source, target, "1.123456789", "EUR"), "amount: Amount must have at most"),
                Arguments.of("missing currency", body(source, target, "10", null), "currency: Currency is required"),
                Arguments.of("invalid currency", body(source, target, "10", "EURO"), "currency: Currency must be a 3-letter code"));
    }

    private TransferResponse createTransfer(Map<String, Object> body) {
        TransferResponse response = postTransfer(uniqueKey(), body)
                .expectStatus().isCreated()
                .expectBody(TransferResponse.class)
                .returnResult().getResponseBody();
        assertThat(response).isNotNull();
        return response;
    }

    private WebTestClient.ResponseSpec postTransfer(String idempotencyKey, Map<String, Object> body) {
        return webTestClient.post().uri(TRANSFERS_URI)
                .header(IDEMPOTENCY_KEY_HEADER, idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .exchange();
    }

    private List<OutboxMessage> outboxMessagesFor(UUID transferId) {
        return outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(transferId.toString()))
                .collectList()
                .block();
    }

    private static String uniqueKey() {
        return UUID.randomUUID().toString();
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
