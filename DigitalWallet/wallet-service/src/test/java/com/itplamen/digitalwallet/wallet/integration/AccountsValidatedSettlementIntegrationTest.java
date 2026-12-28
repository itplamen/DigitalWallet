package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.entity.WalletEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AccountsValidatedSettlementIntegrationTest extends AbstractWalletIntegrationTest {

    private final UUID eventId = UUID.randomUUID();
    private final UUID transferId = UUID.randomUUID();
    private final UUID sourceAccountId = UUID.randomUUID();
    private final UUID targetAccountId = UUID.randomUUID();

    @Test
    void debitsSourceAndCreditsTargetWhenBalanceIsSufficient() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");

        assertThat(reload(source).getBalance()).isEqualByComparingTo("74.50");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("30.50");
    }

    @Test
    void movesTheExactAmountWithoutRoundingErrors() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "0.00000001");

        process("10.12345678", "EUR");

        assertThat(reload(source).getBalance()).isEqualByComparingTo("89.87654322");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("10.12345679");
    }

    @Test
    void allowsTransferOfTheWholeSourceBalance() {
        Wallet source = createWallet(sourceAccountId, "EUR", "25.50");
        Wallet target = createWallet(targetAccountId, "EUR", "0");

        process("25.50", "EUR");

        assertThat(reload(source).getBalance()).isEqualByComparingTo("0");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("25.50");
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_TRANSFER_SETTLED)).hasSize(1);
    }

    @Test
    void matchesWalletsWhenPayloadCurrencyIsLowerCase() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "0");

        process("25.50", "eur");

        assertThat(reload(source).getBalance()).isEqualByComparingTo("74.50");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("25.50");
    }

    @Test
    void usesTheWalletInThePayloadCurrencyWhenAccountsHaveSeveralWallets() {
        Wallet sourceUsd = createWallet(sourceAccountId, "USD", "1000");
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "0");
        Wallet targetUsd = createWallet(targetAccountId, "USD", "0");

        process("25.50", "EUR");

        assertThat(reload(source).getBalance()).isEqualByComparingTo("74.50");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("25.50");
        assertThat(reload(sourceUsd).getBalance()).isEqualByComparingTo("1000");
        assertThat(reload(targetUsd).getBalance()).isEqualByComparingTo("0");
    }

    @Test
    void appendsWalletDebitedAndWalletCreditedDomainEventsToTheEventStore() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");

        List<WalletEvent> sourceEvents = walletEvents(source);
        assertThat(sourceEvents).hasSize(1);
        assertThat(sourceEvents.getFirst().getVersion()).isEqualTo(1L);
        assertThat(sourceEvents.getFirst().getEventType()).isEqualTo(WalletEventType.WALLET_DEBITED.getEventType());
        JsonNode debit = json(sourceEvents.getFirst().getPayload().asString());
        assertThat(debit.get("transferId").asString()).isEqualTo(transferId.toString());
        assertThat(debit.get("walletId").asString()).isEqualTo(source.getId().toString());
        assertThat(debit.get("accountId").asString()).isEqualTo(sourceAccountId.toString());
        assertThat(debit.get("counterpartyAccountId").asString()).isEqualTo(targetAccountId.toString());
        assertThat(debit.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(debit.get("currency").asString()).isEqualTo("EUR");

        List<WalletEvent> targetEvents = walletEvents(target);
        assertThat(targetEvents).hasSize(1);
        assertThat(targetEvents.getFirst().getVersion()).isEqualTo(1L);
        assertThat(targetEvents.getFirst().getEventType()).isEqualTo(WalletEventType.WALLET_CREDITED.getEventType());
        JsonNode credit = json(targetEvents.getFirst().getPayload().asString());
        assertThat(credit.get("walletId").asString()).isEqualTo(target.getId().toString());
        assertThat(credit.get("accountId").asString()).isEqualTo(targetAccountId.toString());
        assertThat(credit.get("counterpartyAccountId").asString()).isEqualTo(sourceAccountId.toString());
        assertThat(credit.get("amount").decimalValue()).isEqualByComparingTo("25.50");
    }

    @Test
    void bumpsTheWalletVersionForEachAppliedEvent() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");
        long sourceVersion = reload(source).getVersion();
        long targetVersion = reload(target).getVersion();

        process("25.50", "EUR");

        assertThat(reload(source).getVersion()).isEqualTo(sourceVersion + 1);
        assertThat(reload(target).getVersion()).isEqualTo(targetVersion + 1);
    }

    @Test
    void recordsACapturedReservationForTheSourceWallet() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");

        Reservation reservation = reservationFor(transferId);
        assertThat(reservation).isNotNull();
        assertThat(reservation.getWalletId()).isEqualTo(source.getId());
        assertThat(reservation.getAmount()).isEqualByComparingTo("25.50");
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.CAPTURED);
    }

    @Test
    void storesWalletDebitedWalletCreditedAndSettledEventsInTheOutbox() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");

        List<OutboxMessage> messages = outboxMessagesFor(transferId);
        assertThat(messages.stream().map(OutboxMessage::getEventType).collect(Collectors.toSet()))
                .isEqualTo(Set.of(
                        WalletEventType.WALLET_DEBITED.getEventType(),
                        WalletEventType.WALLET_CREDITED.getEventType(),
                        WalletEventType.WALLET_TRANSFER_SETTLED.getEventType()));
        assertThat(messages).hasSize(3).allSatisfy(message -> {
            assertThat(message.getAggregateType()).isEqualTo("Wallet");
            assertThat(message.getAggregateId()).isEqualTo(transferId.toString());
            assertThat(message.getCreatedAt()).isNotNull();
        });

        JsonNode debited = json(outboxMessagesFor(transferId, WalletEventType.WALLET_DEBITED).getFirst().getPayload().asString());
        assertThat(debited.get("transferId").asString()).isEqualTo(transferId.toString());
        assertThat(debited.get("walletId").asString()).isEqualTo(source.getId().toString());
        assertThat(debited.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(debited.get("currency").asString()).isEqualTo("EUR");

        JsonNode credited = json(outboxMessagesFor(transferId, WalletEventType.WALLET_CREDITED).getFirst().getPayload().asString());
        assertThat(credited.get("walletId").asString()).isEqualTo(target.getId().toString());
        assertThat(credited.get("amount").decimalValue()).isEqualByComparingTo("25.50");

        JsonNode settled = json(outboxMessagesFor(transferId, WalletEventType.WALLET_TRANSFER_SETTLED).getFirst().getPayload().asString());
        assertThat(settled.get("transferId").asString()).isEqualTo(transferId.toString());
        assertThat(settled.get("status").asString()).isEqualTo("COMPLETED");
        assertThat(settled.get("reason").isNull()).isTrue();
        assertThat(outboxMessagesFor(transferId, WalletEventType.WALLET_TRANSFER_NOT_SETTLED)).isEmpty();
    }

    @Test
    void storesTheConsumedEventInTheInbox() {
        createWallet(sourceAccountId, "EUR", "100");
        createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");

        assertThat(inboxMessagesFor(eventId)).hasSize(1).allSatisfy(message -> {
            assertThat(message.getConsumer()).isEqualTo(ACCOUNTS_VALIDATED_CONSUMER);
            assertThat(message.getProcessedAt()).isNotNull();
        });
    }

    @Test
    void settlesADeliveredEventOnlyOnce() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");
        process("25.50", "EUR");

        assertThat(reload(source).getBalance()).isEqualByComparingTo("74.50");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("30.50");
        assertThat(inboxMessagesFor(eventId)).hasSize(1);
        assertThat(walletEvents(source)).hasSize(1);
        assertThat(outboxMessagesFor(transferId)).hasSize(3);
    }

    @Test
    void ignoresATransferThatAlreadyHasAReservationEvenForANewEventId() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");
        reservationRepository.insertActive(UUID.randomUUID(), source.getId(), transferId, new java.math.BigDecimal("25.50"),
                java.time.Instant.now()).block();

        process("25.50", "EUR");

        assertThat(reload(source).getBalance()).isEqualByComparingTo("100");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("5");
        assertThat(walletEvents(source)).isEmpty();
        assertThat(outboxMessagesFor(transferId)).isEmpty();
        assertThat(inboxMessagesFor(eventId)).hasSize(1);
    }

    @Test
    void recordsInsufficientFundsWithoutMovingMoney() {
        Wallet source = createWallet(sourceAccountId, "EUR", "25.49");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");

        assertNotSettled("INSUFFICIENT_FUNDS");
        assertNothingMoved(source, "25.49", target, "5");
    }

    @Test
    void recordsNotSettledWhenSourceAndTargetAccountsAreTheSame() {
        Wallet wallet = createWallet(sourceAccountId, "EUR", "100");

        walletService.processAccountsValidated(eventId, payload(transferId, sourceAccountId, sourceAccountId, "25.50", "EUR")).block();

        assertNotSettled("SOURCE_AND_TARGET_ACCOUNTS_MUST_DIFFER");
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("100");
        assertThat(walletEvents(wallet)).isEmpty();
    }

    @Test
    void recordsSourceWalletNotFoundWhenNeitherAccountHasAWallet() {
        process("25.50", "EUR");

        assertNotSettled("SOURCE_WALLET_NOT_FOUND");
    }

    @Test
    void recordsSourceWalletNotFoundWhenOnlyTheTargetHasAWallet() {
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");

        assertNotSettled("SOURCE_WALLET_NOT_FOUND");
        assertThat(reload(target).getBalance()).isEqualByComparingTo("5");
        assertThat(walletEvents(target)).isEmpty();
    }

    @Test
    void recordsTargetWalletNotFoundWhenOnlyTheSourceHasAWallet() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");

        process("25.50", "EUR");

        assertNotSettled("TARGET_WALLET_NOT_FOUND");
        assertThat(reload(source).getBalance()).isEqualByComparingTo("100");
        assertThat(walletEvents(source)).isEmpty();
    }

    @Test
    void recordsSourceCurrencyMismatchWhenSourceHasNoWalletInThePayloadCurrency() {
        Wallet source = createWallet(sourceAccountId, "USD", "100");
        Wallet target = createWallet(targetAccountId, "EUR", "5");

        process("25.50", "EUR");

        assertNotSettled("SOURCE_WALLET_CURRENCY_MISMATCH");
        assertNothingMoved(source, "100", target, "5");
    }

    @Test
    void recordsTargetCurrencyMismatchWhenTargetHasNoWalletInThePayloadCurrency() {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        Wallet target = createWallet(targetAccountId, "USD", "5");

        process("25.50", "EUR");

        assertNotSettled("TARGET_WALLET_CURRENCY_MISMATCH");
        assertNothingMoved(source, "100", target, "5");
    }

    @ParameterizedTest(name = "amount={0} currency={1}")
    @CsvSource({
            "0, EUR",
            "-1, EUR",
            "10, EU",
            "10, EURO",
            "10, E1R",
            "1.123456789, EUR",
            "123456789012, EUR"})
    void rejectsInvalidPayloadWithoutStoringAnything(String amount, String currency) {
        Wallet source = createWallet(sourceAccountId, "EUR", "100");
        createWallet(targetAccountId, "EUR", "5");

        assertThatThrownBy(() -> process(amount, currency)).isInstanceOf(IllegalArgumentException.class);

        assertThat(reload(source).getBalance()).isEqualByComparingTo("100");
        assertThat(inboxMessagesFor(eventId)).isEmpty();
        assertThat(outboxMessagesFor(transferId)).isEmpty();
    }

    private void process(String amount, String currency) {
        walletService.processAccountsValidated(eventId, payload(transferId, sourceAccountId, targetAccountId, amount, currency)).block();
    }

    private void assertNotSettled(String reason) {
        List<OutboxMessage> messages = outboxMessagesFor(transferId);
        assertThat(messages).hasSize(1);
        OutboxMessage message = messages.getFirst();
        assertThat(message.getEventType()).isEqualTo(WalletEventType.WALLET_TRANSFER_NOT_SETTLED.getEventType());
        assertThat(message.getAggregateType()).isEqualTo("Wallet");
        JsonNode outcome = json(message.getPayload().asString());
        assertThat(outcome.get("transferId").asString()).isEqualTo(transferId.toString());
        assertThat(outcome.get("status").asString()).isEqualTo("NOT_SETTLED");
        assertThat(outcome.get("reason").asString()).isEqualTo(reason);
        assertThat(reservationFor(transferId)).isNull();
        assertThat(inboxMessagesFor(eventId)).hasSize(1);
    }

    private void assertNothingMoved(Wallet source, String sourceBalance, Wallet target, String targetBalance) {
        assertThat(reload(source).getBalance()).isEqualByComparingTo(sourceBalance);
        assertThat(reload(target).getBalance()).isEqualByComparingTo(targetBalance);
        assertThat(walletEvents(source)).isEmpty();
        assertThat(walletEvents(target)).isEmpty();
    }
}
