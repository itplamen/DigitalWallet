package com.itplamen.digitalwallet.account.integration;

import com.itplamen.digitalwallet.account.TestcontainersConfiguration;
import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.repository.AccountRepository;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "spring.flyway.locations=classpath:db/migration,classpath:db/seed")
class SeedDataIntegrationTest {

    @Autowired
    private AccountRepository accountRepository;
    @Autowired
    private OutboxMessageRepository outboxMessageRepository;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private Flyway flyway;

    @ParameterizedTest
    @CsvSource({
            "a0000000-0000-4000-8000-000000000001, alice@example.com",
            "a0000000-0000-4000-8000-000000000002, bob@example.com",
            "a0000000-0000-4000-8000-000000000003, carol@example.com"})
    void seedsAnEligibleDemoAccountAndPublishesItsCreation(UUID accountId, String email) {
        Account account = accountRepository.findById(accountId).block();

        assertThat(account.getStatus()).isEqualTo(AccountStatus.ACTIVE);
        assertThat(account.getKycChecked()).isTrue();
        assertThat(account.getTransferLimit()).isEqualByComparingTo("5000");
        assertThat(account.getEmail()).isEqualTo(email);
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(createdEventFor(accountId).getPublishedAt()).isNotNull());
        JsonNode payload = objectMapper.readTree(createdEventFor(accountId).getPayload().asString());
        assertThat(payload.get("accountId").asString()).isEqualTo(accountId.toString());
        assertThat(payload.get("email").asString()).isEqualTo(email);
        assertThat(payload.get("name").asString()).isEqualTo(account.getCustomerName());
    }

    @Test
    void startsWithoutTheSeedLocationOnASeededDatabase() {
        Flyway unseeded = Flyway.configure()
                .configuration(flyway.getConfiguration())
                .locations("classpath:db/migration")
                .load();

        assertThatCode(unseeded::validate).doesNotThrowAnyException();
    }

    private OutboxMessage createdEventFor(UUID accountId) {
        List<OutboxMessage> messages = outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(accountId.toString()))
                .collectList()
                .block();
        assertThat(messages).hasSize(1);
        return messages.getFirst();
    }
}
