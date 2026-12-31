package com.itplamen.digitalwallet.account.integration;

import com.itplamen.digitalwallet.account.TestcontainersConfiguration;
import com.itplamen.digitalwallet.account.dto.AccountResponse;
import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.repository.AccountRepository;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.context.annotation.Import;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.test.StepVerifier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@AutoConfigureWebTestClient
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AccountApiIntegrationTest {

    private static final String ACCOUNTS_URI = "/api/v1/accounts";

    @Autowired
    private WebTestClient webTestClient;
    @Autowired
    private AccountRepository accountRepository;
    @Autowired
    private OutboxMessageRepository outboxMessageRepository;
    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void createsAnActiveKycCheckedAccountWithTheDefaultTransferLimit() {
        String accountNumber = newAccountNumber();

        AccountResponse response = webTestClient.post().uri(ACCOUNTS_URI)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(createBody("  " + accountNumber + " "))
                .exchange()
                .expectStatus().isCreated()
                .expectHeader().valueMatches("Location", ACCOUNTS_URI + "/.+")
                .expectBody(AccountResponse.class)
                .returnResult()
                .getResponseBody();

        assertThat(response.accountNumber()).isEqualTo(accountNumber);
        assertThat(response.status()).isEqualTo(AccountStatus.ACTIVE);
        assertThat(response.kycChecked()).isTrue();
        assertThat(response.transferLimit()).isEqualByComparingTo("5000");
        assertThat(accountRepository.findById(response.id()).block().getTransferLimit()).isEqualByComparingTo("5000");
    }

    @Test
    void storesAccountCreatedInTheOutbox() {
        AccountResponse account = create(newAccountNumber());

        List<OutboxMessage> messages = outboxMessagesFor(account.id());

        assertThat(messages).hasSize(1);
        assertThat(messages.getFirst().getEventType()).isEqualTo("AccountCreated");
        JsonNode payload = objectMapper.readTree(messages.getFirst().getPayload().asString());
        assertThat(payload.get("accountId").asString()).isEqualTo(account.id().toString());
        assertThat(payload.get("email").asString()).isEqualTo("customer@example.com");
        assertThat(payload.get("name").asString()).isEqualTo("Test Customer");
    }

    @Test
    void rejectsADuplicateAccountNumberWithConflict() {
        String accountNumber = newAccountNumber();
        create(accountNumber);

        webTestClient.post().uri(ACCOUNTS_URI)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(createBody(accountNumber))
                .exchange()
                .expectStatus().isEqualTo(409)
                .expectBody()
                .jsonPath("$.detail").isEqualTo("Account number already exists: " + accountNumber);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{}",
            "{\"accountNumber\": \" \"}",
            "{\"accountNumber\": \"123456789012345678901234567890123456789012345678901\"}",
            "{\"accountNumber\": \"ACC-1\", \"email\": \"not-an-email\"}"})
    void rejectsAnInvalidCreateRequestWithBadRequest(String body) {
        webTestClient.post().uri(ACCOUNTS_URI)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    void returnsAnExistingAccount() {
        AccountResponse account = create(newAccountNumber());

        webTestClient.get().uri(ACCOUNTS_URI + "/{id}", account.id())
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.id").isEqualTo(account.id().toString())
                .jsonPath("$.accountNumber").isEqualTo(account.accountNumber());
    }

    @Test
    void returnsNotFoundForAnUnknownAccount() {
        webTestClient.get().uri(ACCOUNTS_URI + "/{id}", UUID.randomUUID())
                .exchange()
                .expectStatus().isNotFound();
        updateStatus(UUID.randomUUID(), AccountStatus.SUSPENDED)
                .expectStatus().isNotFound();
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource({
            "ACTIVE,    SUSPENDED",
            "ACTIVE,    CLOSED",
            "SUSPENDED, ACTIVE",
            "SUSPENDED, CLOSED",
            "ACTIVE,    ACTIVE",
            "CLOSED,    CLOSED"})
    void appliesAllowedStatusChanges(AccountStatus current, AccountStatus requested) {
        UUID accountId = accountIn(current);

        updateStatus(accountId, requested)
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo(requested.name());

        assertThat(accountRepository.findById(accountId).block().getStatus()).isEqualTo(requested);
    }

    @ParameterizedTest(name = "CLOSED -> {0}")
    @ValueSource(strings = {"ACTIVE", "SUSPENDED"})
    void rejectsReopeningAClosedAccountWithConflict(AccountStatus requested) {
        UUID accountId = accountIn(AccountStatus.CLOSED);

        updateStatus(accountId, requested).expectStatus().isEqualTo(409);

        assertThat(accountRepository.findById(accountId).block().getStatus()).isEqualTo(AccountStatus.CLOSED);
    }

    @Test
    void refusesToOverwriteAConcurrentlyUpdatedAccount() {
        UUID accountId = create(newAccountNumber()).id();
        Account stale = accountRepository.findById(accountId).block();
        updateStatus(accountId, AccountStatus.SUSPENDED).expectStatus().isOk();
        stale.setStatus(AccountStatus.CLOSED);

        StepVerifier.create(accountRepository.save(stale))
                .expectError(OptimisticLockingFailureException.class)
                .verify();
    }

    @ParameterizedTest(name = "{0} -> eligible {1}, reason {2}")
    @CsvSource(nullValues = "none", value = {
            "ACTIVE,    true,  none",
            "SUSPENDED, false, SUSPENDED",
            "CLOSED,    false, CLOSED"})
    void reportsEligibilityByStatus(AccountStatus status, boolean eligible, String reason) {
        webTestClient.get().uri(ACCOUNTS_URI + "/{id}/eligibility", accountIn(status))
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.eligible").isEqualTo(eligible)
                .jsonPath("$.reason").isEqualTo(reason);
    }

    @Test
    void reportsAnUnknownAccountAsNotEligible() {
        webTestClient.get().uri(ACCOUNTS_URI + "/{id}/eligibility", UUID.randomUUID())
                .exchange()
                .expectStatus().isNotFound()
                .expectBody()
                .jsonPath("$.eligible").isEqualTo(false)
                .jsonPath("$.reason").isEqualTo("NOT_FOUND");
    }

    private UUID accountIn(AccountStatus status) {
        UUID accountId = create(newAccountNumber()).id();
        if (status != AccountStatus.ACTIVE) {
            updateStatus(accountId, status).expectStatus().isOk();
        }
        return accountId;
    }

    private AccountResponse create(String accountNumber) {
        return webTestClient.post().uri(ACCOUNTS_URI)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(createBody(accountNumber))
                .exchange()
                .expectStatus().isCreated()
                .expectBody(AccountResponse.class)
                .returnResult()
                .getResponseBody();
    }

    private WebTestClient.ResponseSpec updateStatus(UUID accountId, AccountStatus status) {
        return webTestClient.put().uri(ACCOUNTS_URI + "/{id}/status", accountId)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("status", status))
                .exchange();
    }

    private Map<String, String> createBody(String accountNumber) {
        return Map.of("accountNumber", accountNumber, "customerName", "Test Customer", "email", "customer@example.com");
    }

    private String newAccountNumber() {
        return "ACC-" + UUID.randomUUID();
    }

    private List<OutboxMessage> outboxMessagesFor(UUID accountId) {
        return outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(accountId.toString()))
                .collectList()
                .block();
    }
}
