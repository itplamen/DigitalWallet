package com.itplamen.digitalwallet.queryservice.integration;

import com.itplamen.digitalwallet.queryservice.TestcontainersConfiguration;
import com.itplamen.digitalwallet.queryservice.entity.InboxMessage;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;
import com.itplamen.digitalwallet.queryservice.entity.WalletBalanceView;
import com.itplamen.digitalwallet.queryservice.repository.WalletBalanceViewRepository;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.index.IndexInfo;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.kafka.core.KafkaTemplate;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class WalletMovementConsumersIntegrationTest {

    private static final String TOPIC = "wallet-events";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private WalletBalanceViewRepository walletBalanceViewRepository;
    @Autowired
    private ReactiveMongoTemplate mongoTemplate;

    private final UUID walletId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();
    private final UUID counterpartyAccountId = UUID.randomUUID();
    private final UUID transferId = UUID.randomUUID();

    @Test
    void aWalletDebitedCreatesTheBalanceViewAndAnOutgoingTransaction() {
        UUID eventId = UUID.randomUUID();

        publishTransfer("WalletDebited", eventId, 1, "74.50");

        WalletBalanceView view = awaitBalanceVersion(1);
        assertThat(view.getAccountId()).isEqualTo(accountId);
        assertThat(view.getCurrency()).isEqualTo("EUR");
        assertThat(view.getBalance()).isEqualByComparingTo("74.50");
        assertThat(view.getReservedBalance()).isEqualByComparingTo("0");
        assertThat(view.getUpdatedAt()).isNotNull();

        TransactionHistory history = awaitHistory(1).getFirst();
        assertThat(history.getId()).isEqualTo(eventId);
        assertThat(history.getType()).isEqualTo(TransactionType.P2P_OUT);
        assertThat(history.getAccountId()).isEqualTo(accountId);
        assertThat(history.getWalletId()).isEqualTo(walletId);
        assertThat(history.getCounterpartyAccountId()).isEqualTo(counterpartyAccountId);
        assertThat(history.getReferenceId()).isEqualTo(transferId);
        assertThat(history.getAmount()).isEqualByComparingTo("25.50");
        assertThat(history.getCurrency()).isEqualTo("EUR");
        assertThat(history.getStatus()).isEqualTo(TransactionState.COMPLETED);
        assertThat(history.getOccurredAt()).isEqualTo(Instant.parse("2026-01-01T10:00:00Z"));
    }

    @Test
    void aWalletCreditedWithATransferIdIsAnIncomingTransfer() {
        publishTransfer("WalletCredited", UUID.randomUUID(), 1, "125.50");

        awaitBalanceVersion(1);
        assertThat(awaitHistory(1).getFirst().getType()).isEqualTo(TransactionType.P2P_IN);
    }

    @Test
    void aWalletCreditedWithAPaymentIdIsADeposit() {
        UUID paymentId = UUID.randomUUID();

        publish("WalletCredited", UUID.randomUUID(), """
                {"paymentId":"%s","walletId":"%s","accountId":"%s","amount":100.00,"currency":"EUR",
                "walletVersion":1,"balanceAfter":100.00,"occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(paymentId, walletId, accountId));

        TransactionHistory history = awaitHistory(1).getFirst();
        assertThat(history.getType()).isEqualTo(TransactionType.DEPOSIT);
        assertThat(history.getReferenceId()).isEqualTo(paymentId);
        assertThat(history.getCounterpartyAccountId()).isNull();
        assertThat(awaitBalanceVersion(1).getBalance()).isEqualByComparingTo("100.00");
    }

    @Test
    void appliesTheNewestWalletVersion() {
        publishTransfer("WalletCredited", UUID.randomUUID(), 1, "100.00");
        awaitBalanceVersion(1);

        publishTransfer("WalletCredited", UUID.randomUUID(), 2, "125.50");

        WalletBalanceView view = awaitBalanceVersion(2);
        assertThat(view.getBalance()).isEqualByComparingTo("125.50");
        assertThat(awaitHistory(2)).hasSize(2);
    }

    @Test
    void ignoresAnOlderWalletVersionButStillRecordsItsTransaction() {
        publishTransfer("WalletCredited", UUID.randomUUID(), 2, "125.50");
        awaitBalanceVersion(2);

        publishTransfer("WalletCredited", UUID.randomUUID(), 1, "100.00");

        assertThat(awaitHistory(2)).hasSize(2);
        WalletBalanceView view = walletBalanceViewRepository.findById(walletId).block();
        assertThat(view.getLastEventVersion()).isEqualTo(2);
        assertThat(view.getBalance()).isEqualByComparingTo("125.50");
    }

    @Test
    void recordsARedeliveredEventOnlyOnce() {
        UUID eventId = UUID.randomUUID();

        publishTransfer("WalletCredited", eventId, 1, "100.00");
        publishTransfer("WalletCredited", eventId, 1, "100.00");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(histories()).hasSize(1);
            assertThat(mongoTemplate.findAll(InboxMessage.class).filter(m -> m.getId().eventId().equals(eventId))
                    .collectList().block()).hasSize(1);
        });
    }

    @Test
    void keepsTheDebitAndTheCreditOfOneEventStreamInSeparateInboxEntries() {
        UUID debitEventId = UUID.randomUUID();
        UUID creditEventId = UUID.randomUUID();

        publishTransfer("WalletDebited", debitEventId, 1, "74.50");
        publishTransfer("WalletCredited", creditEventId, 2, "100.00");

        assertThat(awaitHistory(2)).extracting(TransactionHistory::getType)
                .containsExactlyInAnyOrder(TransactionType.P2P_OUT, TransactionType.P2P_IN);
        assertThat(awaitBalanceVersion(2).getBalance()).isEqualByComparingTo("100.00");
    }

    @Test
    void ignoresOtherWalletEventTypes() {
        publishTransfer("WalletTransferSettled", UUID.randomUUID(), 1, "74.50");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(walletBalanceViewRepository.findById(walletId).block()).isNull();
            assertThat(histories()).isEmpty();
        });
    }

    @Test
    void storesMoneyAsDecimal128() {
        publishTransfer("WalletCredited", UUID.randomUUID(), 1, "100.00");
        awaitBalanceVersion(1);

        org.bson.Document balance = rawDocument("wallet_balance_view", walletId);
        assertThat(balance.get("balance")).isInstanceOf(Decimal128.class);
        assertThat(balance.get("reserved_balance")).isInstanceOf(Decimal128.class);
        assertThat(rawDocument("transaction_history", awaitHistory(1).getFirst().getId()).get("amount")).isInstanceOf(Decimal128.class);
    }

    @Test
    void createsTheDocumentedIndexes() {
        List<String> historyIndexes = mongoTemplate.indexOps("transaction_history").getIndexInfo().map(IndexInfo::getName).collectList().block();
        List<String> balanceIndexes = mongoTemplate.indexOps("wallet_balance_view").getIndexInfo().map(IndexInfo::getName).collectList().block();

        assertThat(historyIndexes).contains("account_id_occurred_at");
        assertThat(balanceIndexes).contains("account_id");
    }

    private WalletBalanceView awaitBalanceVersion(long version) {
        await().atMost(TIMEOUT).until(() -> {
            WalletBalanceView view = walletBalanceViewRepository.findById(walletId).block();
            return view != null && view.getLastEventVersion() == version;
        });
        return walletBalanceViewRepository.findById(walletId).block();
    }

    private List<TransactionHistory> awaitHistory(int count) {
        await().atMost(TIMEOUT).until(() -> histories().size() == count);
        return histories();
    }

    private List<TransactionHistory> histories() {
        return mongoTemplate.find(Query.query(Criteria.where("wallet_id").is(walletId)), TransactionHistory.class).collectList().block();
    }

    private org.bson.Document rawDocument(String collection, UUID id) {
        return mongoTemplate.getCollection(collection)
                .flatMap(documents -> Mono.from(documents.find(new org.bson.Document("_id", id)).first()))
                .block();
    }

    private void publishTransfer(String eventType, UUID eventId, long version, String balanceAfter) {
        publish(eventType, eventId, """
                {"transferId":"%s","walletId":"%s","accountId":"%s","counterpartyAccountId":"%s","amount":25.50,"currency":"EUR",
                "walletVersion":%d,"balanceAfter":%s,"occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(transferId, walletId, accountId, counterpartyAccountId, version, new BigDecimal(balanceAfter)));
    }

    private void publish(String eventType, UUID eventId, String payload) {
        KafkaTestPublisher.publish(kafkaTemplate, TOPIC, walletId.toString(), eventType, eventId, payload);
    }
}
