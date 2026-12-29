package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import com.itplamen.digitalwallet.wallet.service.WithdrawalReservationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;

class WithdrawalAccountValidatedIntegrationTest extends AbstractWalletKafkaIntegrationTest {

    private static final String WITHDRAWAL_ACCOUNT_VALIDATED = "WithdrawalAccountValidated";
    private static final String INBOX_CONSUMER = "wallet-withdrawal-account-validated";

    @Autowired
    private WithdrawalReservationService withdrawalReservationService;
    @MockitoSpyBean
    private WalletOutboxService walletOutboxService;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @ParameterizedTest(name = "balance 100, amount {0} -> {1} left")
    @CsvSource({"25.50, 74.50", "100, 0"})
    void reservesTheFundsInTheWalletOfTheSameCurrency(String amount, String remaining) {
        Wallet wallet = createWallet(accountId, "EUR", "100");
        Wallet otherCurrency = createWallet(accountId, "USD", "100");

        publishWithdrawalAccountValidated(amount);

        awaitOutboxMessage(paymentId, WalletEventType.FUNDS_RESERVED);
        assertThat(reload(wallet).getBalance()).isEqualByComparingTo(remaining);
        assertThat(reload(wallet).getVersion()).isEqualTo(wallet.getVersion() + 1);
        assertThat(reload(otherCurrency).getBalance()).isEqualByComparingTo("100");
        assertThat(walletEvents(wallet)).singleElement().satisfies(event ->
                assertThat(event.getEventType()).isEqualTo(WalletEventType.FUNDS_RESERVED.getEventType()));
        Reservation reservation = reservationFor(paymentId);
        assertThat(reservation.getWalletId()).isEqualTo(wallet.getId());
        assertThat(reservation.getAmount()).isEqualByComparingTo(amount);
        assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        assertThat(outboxMessagesFor(paymentId)).hasSize(1);
    }

    @Test
    void publishesFundsReservedToWalletEvents() {
        Wallet wallet = createWallet(accountId, "EUR", "100");

        publishWithdrawalAccountValidated("25.50");

        ConsumerRecord<String, String> published = awaitPublished(paymentId, WalletEventType.FUNDS_RESERVED);
        OutboxMessage message = awaitOutboxMessage(paymentId, WalletEventType.FUNDS_RESERVED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = json(published.value());
        assertThat(payload.get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(payload.get("walletId").asString()).isEqualTo(wallet.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(accountId.toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("25.50");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(
                awaitOutboxMessage(paymentId, WalletEventType.FUNDS_RESERVED).getPublishedAt()).isNotNull());
    }

    @Test
    void reservesOnlyOnceWhenTheEventIsRedelivered() {
        Wallet wallet = createWallet(accountId, "EUR", "100");
        publishWithdrawalAccountValidated("25.50");
        awaitOutboxMessage(paymentId, WalletEventType.FUNDS_RESERVED);

        publishWithdrawalAccountValidated("25.50");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(reload(wallet).getBalance()).isEqualByComparingTo("74.50");
            assertThat(walletEvents(wallet)).hasSize(1);
            assertThat(outboxMessagesFor(paymentId)).hasSize(1);
        });
    }

    @ParameterizedTest(name = "wallet {0} {1} -> {2}")
    @CsvSource({
            "NONE, 0,     WALLET_NOT_FOUND",
            "USD,  100,   CURRENCY_MISMATCH",
            "EUR,  25.49, INSUFFICIENT_FUNDS"})
    void doesNotReserveWhenAValidationFails(String walletCurrency, String balance, String reason) {
        Wallet wallet = walletCurrency.equals("NONE") ? null : createWallet(accountId, walletCurrency, balance);

        publishWithdrawalAccountValidated("25.50");

        OutboxMessage message = awaitOutboxMessage(paymentId, WalletEventType.FUNDS_RESERVATION_FAILED);
        assertThat(json(message.getPayload().asString()).get("reason").asString()).isEqualTo(reason);
        ConsumerRecord<String, String> published = awaitPublished(paymentId, WalletEventType.FUNDS_RESERVATION_FAILED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        assertThat(json(published.value()).get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(json(published.value()).get("reason").asString()).isEqualTo(reason);
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        assertThat(outboxMessagesFor(paymentId)).hasSize(1);
        assertThat(reservationFor(paymentId)).isNull();
        if (wallet != null) {
            assertThat(reload(wallet).getBalance()).isEqualByComparingTo(balance);
            assertThat(walletEvents(wallet)).isEmpty();
        }
    }

    @Test
    void rollsBackTheReservationWhenTheOutboxWriteFails() {
        Wallet wallet = createWallet(accountId, "EUR", "100");
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(walletOutboxService).save(any(), any(), any(), any());
        PaymentAccountValidatedEvent event =
                new PaymentAccountValidatedEvent(accountId, new BigDecimal("25.50"), "EUR", paymentId);

        assertThatThrownBy(() -> withdrawalReservationService.reserveFunds(eventId, event).block())
                .hasMessage("outbox failed");

        assertThat(reload(wallet).getBalance()).isEqualByComparingTo("100");
        assertThat(reload(wallet).getVersion()).isEqualTo(wallet.getVersion());
        assertThat(walletEvents(wallet)).isEmpty();
        assertThat(reservationFor(paymentId)).isNull();
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).isEmpty();
    }

    private void publishWithdrawalAccountValidated(String amount) {
        publishAccountEvent(WITHDRAWAL_ACCOUNT_VALIDATED, paymentId, eventId,
                new PaymentAccountValidatedEvent(accountId, new BigDecimal(amount), "EUR", paymentId));
    }
}
