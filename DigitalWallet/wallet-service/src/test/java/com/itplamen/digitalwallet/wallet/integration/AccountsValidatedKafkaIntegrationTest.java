package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class AccountsValidatedKafkaIntegrationTest extends AbstractWalletKafkaIntegrationTest {

    private static final String ACCOUNTS_VALIDATED = "AccountsValidated";

    private final UUID eventId = UUID.randomUUID();
    private final UUID transferId = UUID.randomUUID();
    private final UUID sourceAccountId = UUID.randomUUID();
    private final UUID targetAccountId = UUID.randomUUID();

    @Test
    void storesInboxRecordWhenAccountsValidatedIsConsumed() {
        createWallet(sourceAccountId, "EUR", "100");
        createWallet(targetAccountId, "EUR", "5");

        publishAccountsValidated(eventId, "25.50");

        await().atMost(TIMEOUT).until(() -> !inboxMessagesFor(eventId).isEmpty());
        assertThat(inboxMessagesFor(eventId)).hasSize(1).allSatisfy(message -> {
            assertThat(message.getConsumer()).isEqualTo(ACCOUNTS_VALIDATED_CONSUMER);
            assertThat(message.getProcessedAt()).isNotNull();
        });
    }

    @Test
    void debitsSourceCreditsTargetAndStoresEventsWhenAccountsValidatedIsConsumed() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        publishAccountsValidated(eventId, "25.50");

        awaitOutboxMessage(transferId, WalletEventType.WALLET_TRANSFER_SETTLED);
        assertThat(reload(source).getBalance()).isEqualByComparingTo("74.50");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("30.50");
        assertThat(walletEvents(source)).singleElement().satisfies(event -> assertThat(event.getEventType()).isEqualTo(WalletEventType.WALLET_DEBITED.getEventType()));
        assertThat(walletEvents(target)).singleElement().satisfies(event -> assertThat(event.getEventType()).isEqualTo(WalletEventType.WALLET_CREDITED.getEventType()));
        Reservation reservation = reservationFor(transferId);
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.CAPTURED);
        assertThat(reservation.getWalletId()).isEqualTo(source.getId());
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_DEBITED)).hasSize(1);
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_CREDITED)).hasSize(1);
    }

    @Test
    void publishesWalletDebitedWalletCreditedAndSettledEventsToWalletEvents() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        publishAccountsValidated(eventId, "25.50");

        for (WalletEventType eventType : List.of(WalletEventType.WALLET_DEBITED, WalletEventType.WALLET_CREDITED, WalletEventType.WALLET_TRANSFER_SETTLED)) {
            OutboxMessage stored = awaitOutboxMessage(transferId, eventType);
            await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(outboxMessagesFor(transferId, eventType).getFirst().getPublishedAt()).isNotNull());
            ConsumerRecord<String, String> published = awaitPublished(transferId, eventType);
            assertThat(published.key()).isEqualTo(transferId.toString());
            assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(stored.getId().toString());
        }

        JsonNode debited = json(awaitPublished(transferId, WalletEventType.WALLET_DEBITED).value());
        assertThat(debited.get("transferId").asString()).isEqualTo(transferId.toString());
        assertThat(debited.get("walletId").asString()).isEqualTo(source.getId().toString());
        assertThat(debited.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(debited.get("currency").asString()).isEqualTo("EUR");

        JsonNode credited = json(awaitPublished(transferId, WalletEventType.WALLET_CREDITED).value());
        assertThat(credited.get("walletId").asString()).isEqualTo(target.getId().toString());
        assertThat(credited.get("amount").decimalValue()).isEqualByComparingTo("25.50");

        JsonNode settled = json(awaitPublished(transferId, WalletEventType.WALLET_TRANSFER_SETTLED).value());
        assertThat(settled.get("transferId").asString()).isEqualTo(transferId.toString());
        assertThat(settled.get("status").asString()).isEqualTo("COMPLETED");
    }

    @Test
    void publishesWalletTransferNotSettledWithoutMovingMoneyWhenFundsAreInsufficient() {
        Wallet source = createWallet(sourceAccountId, "EUR", "10");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        publishAccountsValidated(eventId, "25.50");

        assertPublishedNotSettled("INSUFFICIENT_FUNDS");
        assertThat(reload(source).getBalance()).isEqualByComparingTo("10");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("5");
        assertThat(walletEvents(source)).isEmpty();
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_DEBITED)).isEmpty();
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_CREDITED)).isEmpty();
    }

    @Test
    void publishesNotSettledWithTheReasonWhenSourceAndTargetAccountsAreTheSame() {
        Wallet wallet = createWallet(sourceAccountId, "EUR", "100");

        publish(ACCOUNTS_VALIDATED, eventId, sourceAccountId, sourceAccountId, "25.50", "EUR");

        assertPublishedNotSettled("SOURCE_AND_TARGET_ACCOUNTS_MUST_DIFFER");
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("100");
    }

    @Test
    void publishesNotSettledWithTheReasonWhenTheSourceWalletIsMissing() {
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        publishAccountsValidated(eventId, "25.50");

        assertPublishedNotSettled("SOURCE_WALLET_NOT_FOUND");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("5");
    }

    @Test
    void publishesNotSettledWithTheReasonWhenTheTargetWalletIsMissing() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");

        publishAccountsValidated(eventId, "25.50");

        assertPublishedNotSettled("TARGET_WALLET_NOT_FOUND");
        assertThat(reload(source).getBalance()).isEqualByComparingTo("100");
    }

    @Test
    void publishesNotSettledWithTheReasonWhenTheSourceWalletCurrencyDiffers() {
        Wallet source = createWallet(sourceAccountId, "USD", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        publishAccountsValidated(eventId, "25.50");

        assertPublishedNotSettled("SOURCE_WALLET_CURRENCY_MISMATCH");
        assertThat(reload(source).getBalance()).isEqualByComparingTo("100");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("5");
    }

    @Test
    void publishesNotSettledWithTheReasonWhenTheTargetWalletCurrencyDiffers() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "USD", "5");

        publishAccountsValidated(eventId, "25.50");

        assertPublishedNotSettled("TARGET_WALLET_CURRENCY_MISMATCH");
        assertThat(reload(source).getBalance()).isEqualByComparingTo("100");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("5");
    }

    @Test
    void settlesARedeliveredAccountsValidatedEventOnlyOnce() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");
        publishAccountsValidated(eventId, "25.50");
        awaitOutboxMessage(transferId, WalletEventType.WALLET_TRANSFER_SETTLED);

        publishAccountsValidated(eventId, "25.50");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(source).getBalance()).isEqualByComparingTo("74.50");
            assertThat(reload(target).getBalance()).isEqualByComparingTo("30.50");
            assertThat(inboxMessagesFor(eventId)).hasSize(1);
            assertThat(outboxMessagesFor(transferId)).hasSize(3);
        });
    }

    @Test
    void ignoresOtherAccountEvents() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        createWallet(targetAccountId, "EUR", "5");

        publish("AccountsRejected", eventId, "25.50");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(inboxMessagesFor(eventId)).isEmpty();
            assertThat(outboxMessagesFor(transferId)).isEmpty();
            assertThat(reload(source).getBalance()).isEqualByComparingTo("100");
        });
    }

    private void assertPublishedNotSettled(String reason) {
        ConsumerRecord<String, String> published = awaitPublished(transferId, WalletEventType.WALLET_TRANSFER_NOT_SETTLED);
        JsonNode outcome = json(published.value());
        assertThat(published.key()).isEqualTo(transferId.toString());
        assertThat(outcome.get("transferId").asString()).isEqualTo(transferId.toString());
        assertThat(outcome.get("status").asString()).isEqualTo("NOT_SETTLED");
        assertThat(outcome.get("reason").asString()).isNotBlank().isEqualTo(reason);
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_TRANSFER_SETTLED)).isEmpty();
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_DEBITED)).isEmpty();
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_CREDITED)).isEmpty();
    }

    private void publishAccountsValidated(UUID eventId, String amount) {
        publish(ACCOUNTS_VALIDATED, eventId, amount);
    }

    private void publish(String eventType, UUID eventId, String amount) {
        publish(eventType, eventId, sourceAccountId, targetAccountId, amount, "EUR");
    }

    private void publish(String eventType, UUID eventId, UUID source, UUID target, String amount, String currency) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("id", transferId);
        payload.put("sourceAccountId", source);
        payload.put("targetAccountId", target);
        payload.put("amount", new BigDecimal(amount));
        payload.put("currency", currency);

        publishAccountEvent(eventType, transferId, eventId, payload);
    }

}
