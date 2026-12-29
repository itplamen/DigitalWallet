package com.itplamen.digitalwallet.queryservice.integration;

import com.itplamen.digitalwallet.queryservice.TestcontainersConfiguration;
import com.itplamen.digitalwallet.queryservice.entity.InboxMessage;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;
import com.itplamen.digitalwallet.queryservice.entity.WalletBalanceView;
import com.itplamen.digitalwallet.queryservice.repository.TransactionHistoryRepository;
import com.itplamen.digitalwallet.queryservice.repository.WalletBalanceViewRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class WalletFundsConsumersIntegrationTest {

    private static final String TOPIC = "wallet-events";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String RESERVED_AT = "2026-01-01T10:00:00Z";
    private static final String SETTLED_AT = "2026-01-01T10:05:00Z";

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private WalletBalanceViewRepository walletBalanceViewRepository;
    @Autowired
    private TransactionHistoryRepository transactionHistoryRepository;
    @Autowired
    private ReactiveMongoTemplate mongoTemplate;

    private final UUID paymentId = UUID.randomUUID();
    private final UUID walletId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @Test
    void aReservationMovesFundsToTheReservedBalanceAsAPendingWithdrawal() {
        publishReserved(UUID.randomUUID());

        WalletBalanceView balance = awaitReserved(1, "25.50");
        assertThat(balance.getBalance()).isEqualByComparingTo("74.50");
        assertThat(balance.getAccountId()).isEqualTo(accountId);
        assertThat(balance.getCurrency()).isEqualTo("EUR");

        TransactionHistory history = awaitHistory(TransactionState.PENDING);
        assertThat(history.getType()).isEqualTo(TransactionType.WITHDRAWAL);
        assertThat(history.getAccountId()).isEqualTo(accountId);
        assertThat(history.getWalletId()).isEqualTo(walletId);
        assertThat(history.getReferenceId()).isEqualTo(paymentId);
        assertThat(history.getAmount()).isEqualByComparingTo("25.50");
        assertThat(history.getOccurredAt()).isEqualTo(Instant.parse(RESERVED_AT));
    }

    @Test
    void aCaptureCompletesTheWithdrawalAndClearsTheReservedBalance() {
        publishReserved(UUID.randomUUID());
        awaitReserved(1, "25.50");

        publishCaptured(UUID.randomUUID());

        assertThat(awaitReserved(2, "0").getBalance()).isEqualByComparingTo("74.50");
        assertThat(awaitHistory(TransactionState.COMPLETED).getOccurredAt()).isEqualTo(Instant.parse(RESERVED_AT));
    }

    @Test
    void aReleaseFailsTheWithdrawalAndReturnsTheFunds() {
        publishReserved(UUID.randomUUID());
        awaitReserved(1, "25.50");

        publishReleased(UUID.randomUUID());

        assertThat(awaitReserved(2, "0").getBalance()).isEqualByComparingTo("100.00");
        awaitHistory(TransactionState.FAILED);
    }

    @Test
    void convergesWhenTheCaptureArrivesBeforeTheReservation() {
        publishCaptured(UUID.randomUUID());
        awaitReserved(2, "-25.50");

        publishReserved(UUID.randomUUID());

        WalletBalanceView balance = awaitReserved(2, "0");
        assertThat(balance.getBalance()).isEqualByComparingTo("74.50");
        TransactionHistory history = awaitHistory(TransactionState.COMPLETED);
        assertThat(history.getOccurredAt()).isEqualTo(Instant.parse(RESERVED_AT));
    }

    @Test
    void reservesOnlyOnceWhenTheEventIsRedelivered() {
        UUID eventId = UUID.randomUUID();

        publishReserved(eventId);
        publishReserved(eventId);

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(walletBalanceViewRepository.findById(walletId).block().getReservedBalance()).isEqualByComparingTo("25.50");
            assertThat(mongoTemplate.findAll(InboxMessage.class)
                    .filter(message -> message.getId().eventId().equals(eventId))
                    .count().block()).isEqualTo(1);
        });
    }

    private WalletBalanceView awaitReserved(long version, String reservedBalance) {
        await().atMost(TIMEOUT).untilAsserted(() -> {
            WalletBalanceView view = walletBalanceViewRepository.findById(walletId).block();
            assertThat(view).isNotNull();
            assertThat(view.getLastEventVersion()).isEqualTo(version);
            assertThat(view.getReservedBalance()).isEqualByComparingTo(reservedBalance);
        });
        return walletBalanceViewRepository.findById(walletId).block();
    }

    private TransactionHistory awaitHistory(TransactionState state) {
        await().atMost(TIMEOUT).until(() -> {
            TransactionHistory history = transactionHistoryRepository.findById(paymentId).block();
            return history != null && history.getStatus() == state;
        });
        return transactionHistoryRepository.findById(paymentId).block();
    }

    private void publishReserved(UUID eventId) {
        publish("FundsReserved", eventId, 1, "74.50", RESERVED_AT);
    }

    private void publishCaptured(UUID eventId) {
        publish("FundsCaptured", eventId, 2, "74.50", SETTLED_AT);
    }

    private void publishReleased(UUID eventId) {
        publish("FundsReleased", eventId, 2, "100.00", SETTLED_AT);
    }

    private void publish(String eventType, UUID eventId, long version, String balanceAfter, String occurredAt) {
        KafkaTestPublisher.publish(kafkaTemplate, TOPIC, paymentId.toString(), eventType, eventId, """
                {"paymentId":"%s","walletId":"%s","accountId":"%s","amount":25.50,"currency":"EUR",
                "walletVersion":%d,"balanceAfter":%s,"occurredAt":"%s"}
                """.formatted(paymentId, walletId, accountId, version, balanceAfter, occurredAt));
    }
}
