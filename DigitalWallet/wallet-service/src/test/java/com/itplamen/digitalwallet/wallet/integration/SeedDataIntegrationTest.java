package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.wallet.TestcontainersConfiguration;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.entity.WalletEvent;
import com.itplamen.digitalwallet.wallet.repository.WalletEventRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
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
    private WalletRepository walletRepository;
    @Autowired
    private WalletEventRepository walletEventRepository;
    @Autowired
    private OutboxMessageRepository outboxMessageRepository;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private Flyway flyway;

    @ParameterizedTest
    @CsvSource({
            "a0000000-0000-4000-8000-000000000001, b0000000-0000-4000-8000-000000000001",
            "a0000000-0000-4000-8000-000000000002, b0000000-0000-4000-8000-000000000002",
            "a0000000-0000-4000-8000-000000000003, b0000000-0000-4000-8000-000000000003"})
    void seedsAFundedWalletWhoseBalanceComesFromItsPublishedEvents(UUID accountId, UUID walletId) {
        Wallet wallet = walletRepository.findById(walletId).block();

        assertThat(wallet.getAccountId()).isEqualTo(accountId);
        assertThat(wallet.getCurrency()).isEqualTo("EUR");
        assertThat(wallet.getBalance()).isEqualByComparingTo("10000");
        assertThat(wallet.getVersion()).isEqualTo(1);

        List<WalletEvent> events = walletEventRepository.findAll()
                .filter(event -> event.getWalletId().equals(walletId))
                .collectList()
                .block();
        assertThat(events).hasSize(1);
        assertThat(events.getFirst().getEventType()).isEqualTo("WalletCredited");
        assertCredit(read(events.getFirst().getPayload().asString()), wallet);

        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(creditPublishedFor(walletId).getPublishedAt()).isNotNull());
        assertCredit(read(creditPublishedFor(walletId).getPayload().asString()), wallet);
    }

    @Test
    void startsWithoutTheSeedLocationOnASeededDatabase() {
        Flyway unseeded = Flyway.configure()
                .configuration(flyway.getConfiguration())
                .locations("classpath:db/migration")
                .load();

        assertThatCode(unseeded::validate).doesNotThrowAnyException();
    }

    private void assertCredit(WalletMovementEvent credit, Wallet wallet) {
        assertThat(credit.walletId()).isEqualTo(wallet.getId());
        assertThat(credit.accountId()).isEqualTo(wallet.getAccountId());
        assertThat(credit.amount()).isEqualByComparingTo(wallet.getBalance());
        assertThat(credit.balanceAfter()).isEqualByComparingTo(wallet.getBalance());
        assertThat(credit.currency()).isEqualTo(wallet.getCurrency());
        assertThat(credit.walletVersion()).isEqualTo(wallet.getVersion());
        assertThat(credit.occurredAt()).isNotNull();
        assertThat(credit.transferId()).isNull();
        assertThat(credit.paymentId()).isNull();
    }

    private WalletMovementEvent read(String payload) {
        return objectMapper.readValue(payload, WalletMovementEvent.class);
    }

    private OutboxMessage creditPublishedFor(UUID walletId) {
        List<OutboxMessage> messages = outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(walletId.toString()))
                .collectList()
                .block();
        assertThat(messages).hasSize(1);
        return messages.getFirst();
    }
}
