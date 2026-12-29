package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.TestcontainersConfiguration;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.platform.idempotency.entity.IdempotencyKey;
import com.itplamen.digitalwallet.platform.idempotency.repository.IdempotencyKeyRepository;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Import(TestcontainersConfiguration.class)
@AutoConfigureWebTestClient
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
abstract class AbstractWithdrawalIntegrationTest {

    @Autowired
    private WebTestClient webTestClient;
    @Autowired
    protected PaymentRepository paymentRepository;
    @Autowired
    protected OutboxMessageRepository outboxMessageRepository;
    @Autowired
    protected IdempotencyKeyRepository idempotencyKeyRepository;
    @Autowired
    protected ObjectMapper objectMapper;

    protected final UUID accountId = UUID.randomUUID();
    protected final String idempotencyKey = UUID.randomUUID().toString();

    protected WebTestClient.ResponseSpec postWithdrawal(String amount, String currency) {
        return webTestClient.post().uri("/api/v1/withdrawals")
                .header("Idempotency-Key", idempotencyKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("accountId", accountId, "amount", new BigDecimal(amount), "currency", currency))
                .exchange();
    }

    protected List<Payment> payments() {
        return paymentRepository.findAll()
                .filter(payment -> payment.getAccountId().equals(accountId))
                .collectList()
                .block();
    }

    protected List<OutboxMessage> outboxMessages() {
        return outboxMessageRepository.findAll()
                .filter(message -> accountId.toString().equals(payload(message).get("accountId").asString()))
                .collectList()
                .block();
    }

    protected IdempotencyKey storedIdempotencyKey() {
        return idempotencyKeyRepository.findById(idempotencyKey).block();
    }

    protected JsonNode payload(OutboxMessage message) {
        return objectMapper.readTree(message.getPayload().asString());
    }
}
