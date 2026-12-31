package com.itplamen.digitalwallet.queryservice.integration;

import com.itplamen.digitalwallet.queryservice.TestcontainersConfiguration;
import com.itplamen.digitalwallet.queryservice.entity.OperationKind;
import com.itplamen.digitalwallet.queryservice.entity.OperationState;
import com.itplamen.digitalwallet.queryservice.entity.OperationStatus;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;
import com.itplamen.digitalwallet.queryservice.entity.WalletBalanceView;
import com.itplamen.digitalwallet.queryservice.repository.OperationStatusRepository;
import com.itplamen.digitalwallet.queryservice.repository.TransactionHistoryRepository;
import com.itplamen.digitalwallet.queryservice.repository.WalletBalanceViewRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Import(TestcontainersConfiguration.class)
@AutoConfigureWebTestClient
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class QueryApiIntegrationTest {

    private static final Instant CREATED_AT = Instant.parse("2026-01-01T10:00:00Z");

    @Autowired
    private WebTestClient webTestClient;
    @Autowired
    private WalletBalanceViewRepository walletBalanceViewRepository;
    @Autowired
    private TransactionHistoryRepository transactionHistoryRepository;
    @Autowired
    private OperationStatusRepository operationStatusRepository;

    private final UUID accountId = UUID.randomUUID();

    @Test
    void returnsTheAccountBalancesOrderedByCurrency() {
        saveBalance("USD", "5", "0");
        saveBalance("EUR", "74.50", "25.50");

        webTestClient.get().uri("/api/v1/balances?accountId={id}", accountId)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.length()").isEqualTo(2)
                .jsonPath("$[0].currency").isEqualTo("EUR")
                .jsonPath("$[0].available").isEqualTo(74.50)
                .jsonPath("$[0].reserved").isEqualTo(25.50)
                .jsonPath("$[1].currency").isEqualTo("USD");
    }

    @Test
    void returnsNoBalancesForAnAccountWithoutWallets() {
        webTestClient.get().uri("/api/v1/balances?accountId={id}", accountId)
                .exchange()
                .expectStatus().isOk()
                .expectBody().json("[]");
    }

    @Test
    void returnsTransactionsNewestFirstInPages() {
        UUID oldest = saveTransaction(CREATED_AT);
        UUID newest = saveTransaction(CREATED_AT.plusSeconds(120));
        UUID middle = saveTransaction(CREATED_AT.plusSeconds(60));

        webTestClient.get().uri("/api/v1/transactions?accountId={id}&size=2", accountId)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.length()").isEqualTo(2)
                .jsonPath("$[0].operationId").isEqualTo(newest.toString())
                .jsonPath("$[0].type").isEqualTo("DEPOSIT")
                .jsonPath("$[0].status").isEqualTo("COMPLETED")
                .jsonPath("$[1].operationId").isEqualTo(middle.toString());
        webTestClient.get().uri("/api/v1/transactions?accountId={id}&size=2&page=1", accountId)
                .exchange()
                .expectBody()
                .jsonPath("$.length()").isEqualTo(1)
                .jsonPath("$[0].operationId").isEqualTo(oldest.toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "/api/v1/balances",
            "/api/v1/balances?accountId=not-a-uuid",
            "/api/v1/transactions?accountId=a0000000-0000-4000-8000-000000000001&page=-1",
            "/api/v1/transactions?accountId=a0000000-0000-4000-8000-000000000001&size=0",
            "/api/v1/transactions?accountId=a0000000-0000-4000-8000-000000000001&size=101",
            "/api/v1/operations/not-a-uuid"})
    void rejectsInvalidParametersWithBadRequest(String uri) {
        webTestClient.get().uri(uri)
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    void returnsTheStatusOfAnOperation() {
        UUID operationId = UUID.randomUUID();
        operationStatusRepository.save(OperationStatus.builder()
                .id(operationId)
                .kind(OperationKind.WITHDRAWAL)
                .status(OperationState.FAILED)
                .failureReason("INSUFFICIENT_FUNDS")
                .amount(new BigDecimal("10"))
                .currency("EUR")
                .sourceAccountId(accountId)
                .createdAt(CREATED_AT)
                .updatedAt(CREATED_AT)
                .build()).block();

        webTestClient.get().uri("/api/v1/operations/{id}", operationId)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.operationId").isEqualTo(operationId.toString())
                .jsonPath("$.kind").isEqualTo("WITHDRAWAL")
                .jsonPath("$.status").isEqualTo("FAILED")
                .jsonPath("$.failureReason").isEqualTo("INSUFFICIENT_FUNDS")
                .jsonPath("$.sourceAccountId").isEqualTo(accountId.toString());
    }

    @Test
    void returnsNotFoundForAnUnknownOperation() {
        webTestClient.get().uri("/api/v1/operations/{id}", UUID.randomUUID())
                .exchange()
                .expectStatus().isNotFound();
    }

    private void saveBalance(String currency, String available, String reserved) {
        walletBalanceViewRepository.save(WalletBalanceView.builder()
                .id(UUID.randomUUID())
                .accountId(accountId)
                .currency(currency)
                .balance(new BigDecimal(available))
                .reservedBalance(new BigDecimal(reserved))
                .lastEventVersion(1)
                .updatedAt(CREATED_AT)
                .build()).block();
    }

    private UUID saveTransaction(Instant occurredAt) {
        UUID operationId = UUID.randomUUID();
        transactionHistoryRepository.save(TransactionHistory.builder()
                .id(UUID.randomUUID())
                .accountId(accountId)
                .walletId(UUID.randomUUID())
                .type(TransactionType.DEPOSIT)
                .amount(BigDecimal.TEN)
                .currency("EUR")
                .status(TransactionState.COMPLETED)
                .referenceId(operationId)
                .occurredAt(occurredAt)
                .build()).block();
        return operationId;
    }
}
