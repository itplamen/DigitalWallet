package com.itplamen.digitalwallet.account.integration;

import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.event.AccountEventType;
import com.itplamen.digitalwallet.account.event.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.account.service.OutboxMessageService;
import com.itplamen.digitalwallet.account.service.WithdrawalRequestConsumerService;
import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;

@Import(WithdrawalRequestedIntegrationTest.PaymentEventsTopic.class)
class WithdrawalRequestedIntegrationTest extends AbstractAccountKafkaIntegrationTest {

    private static final String PAYMENT_EVENTS_TOPIC = "payment-events";
    private static final String WITHDRAWAL_REQUESTED = "WithdrawalRequested";
    private static final String INBOX_CONSUMER = "account-withdrawal-validator";

    @TestConfiguration(proxyBeanMethods = false)
    static class PaymentEventsTopic {

        @Bean
        NewTopic paymentEventsTopic() {
            return TopicBuilder.name(PAYMENT_EVENTS_TOPIC).partitions(3).replicas(1).build();
        }
    }

    @Autowired
    private WithdrawalRequestConsumerService withdrawalRequestConsumerService;
    @MockitoSpyBean
    private OutboxMessageService outboxMessageService;

    private final UUID paymentId = UUID.randomUUID();
    private final UUID eventId = UUID.randomUUID();

    @ParameterizedTest(name = "amount {0} with limit 1000")
    @ValueSource(strings = {"25.50", "1000"})
    void storesWithdrawalAccountValidatedForAnEligibleAccount(String amount) {
        Account account = accountIn("ACTIVE");

        publishWithdrawalRequested(account, amount);

        OutboxMessage message = awaitOutboxMessage(paymentId, AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED);
        assertValidatedPayload(message.getPayload().asString(), account, amount);
        InboxMessage inboxMessage = awaitInboxMessage(eventId, INBOX_CONSUMER);
        assertThat(inboxMessage.getProcessedAt()).isNotNull();
        assertThat(outboxMessagesFor(paymentId, AccountEventType.PAYMENT_ACCOUNT_REJECTED)).isEmpty();
    }

    @Test
    void publishesWithdrawalAccountValidatedToAccountEventsTopic() {
        Account account = accountIn("ACTIVE");

        publishWithdrawalRequested(account, "25.50");

        ConsumerRecord<String, String> published =
                awaitPublished(paymentId, AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED);
        OutboxMessage message = awaitOutboxMessage(paymentId, AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        assertValidatedPayload(published.value(), account, "25.50");
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(
                awaitOutboxMessage(paymentId, AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED).getPublishedAt()).isNotNull());
    }

    @ParameterizedTest(name = "{0}, KYC {1}, amount {2} -> {3}")
    @CsvSource({
            "MISSING,   true,  25.50,   ACCOUNT_NOT_FOUND",
            "ACTIVE,    false, 25.50,   ACCOUNT_KYC_NOT_CHECKED",
            "ACTIVE,    true,  1000.01, PAYMENT_LIMIT_EXCEEDED",
            "SUSPENDED, true,  25.50,   ACCOUNT_ACCOUNT_SUSPENDED",
            "CLOSED,    true,  25.50,   ACCOUNT_ACCOUNT_CLOSED"})
    void publishesPaymentAccountRejectedForAnIneligibleAccount(
            String state, boolean kycChecked, String amount, String reason) {
        Account account = state.equals("MISSING")
                ? accountIn(state)
                : save(account(AccountStatus.valueOf(state), kycChecked));

        publishWithdrawalRequested(account, amount);

        ConsumerRecord<String, String> published =
                awaitPublished(paymentId, AccountEventType.PAYMENT_ACCOUNT_REJECTED);
        OutboxMessage message = awaitOutboxMessage(paymentId, AccountEventType.PAYMENT_ACCOUNT_REJECTED);
        assertThat(headerValue(published, EventHeaders.EVENT_ID)).isEqualTo(message.getId().toString());
        JsonNode payload = objectMapper.readTree(published.value());
        assertThat(payload.get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(payload.get("reason").asString()).isEqualTo(reason);
        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        assertThat(outboxMessagesFor(paymentId, AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED)).isEmpty();
    }

    @Test
    void rejectsARedeliveredWithdrawalRequestedOnlyOnce() {
        Account account = accountIn("SUSPENDED");
        publishWithdrawalRequested(account, "25.50");
        awaitOutboxMessage(paymentId, AccountEventType.PAYMENT_ACCOUNT_REJECTED);

        publishWithdrawalRequested(account, "25.50");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessagesFor(paymentId, AccountEventType.PAYMENT_ACCOUNT_REJECTED)).hasSize(1);
            assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void rollsBackTheInboxRecordWhenTheRejectionWriteFails() {
        Account account = accountIn("CLOSED");
        WithdrawalRequestedEvent event =
                new WithdrawalRequestedEvent(paymentId, account.getId(), new BigDecimal("25.50"), "EUR");
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(outboxMessageService).savePaymentAccountRejected(any());

        assertThatThrownBy(() -> withdrawalRequestConsumerService.handle(eventId, event).block())
                .hasMessage("outbox failed");

        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).isEmpty();
        assertThat(outboxMessagesFor(paymentId, AccountEventType.PAYMENT_ACCOUNT_REJECTED)).isEmpty();
    }

    @Test
    void processesRedeliveredWithdrawalRequestedOnlyOnce() {
        Account account = accountIn("ACTIVE");
        publishWithdrawalRequested(account, "25.50");
        awaitOutboxMessage(paymentId, AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED);

        publishWithdrawalRequested(account, "25.50");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(outboxMessagesFor(paymentId, AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED)).hasSize(1);
            assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).hasSize(1);
        });
    }

    @Test
    void rollsBackTheInboxRecordWhenTheOutboxWriteFails() {
        Account account = accountIn("ACTIVE");
        WithdrawalRequestedEvent event =
                new WithdrawalRequestedEvent(paymentId, account.getId(), new BigDecimal("25.50"), "EUR");
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(outboxMessageService).saveWithdrawalAccountValidated(any());

        assertThatThrownBy(() -> withdrawalRequestConsumerService.handle(eventId, event).block())
                .hasMessage("outbox failed");

        assertThat(inboxMessagesFor(eventId, INBOX_CONSUMER)).isEmpty();
        assertThat(outboxMessagesFor(paymentId, AccountEventType.WITHDRAWAL_ACCOUNT_VALIDATED)).isEmpty();
    }

    private void publishWithdrawalRequested(Account account, String amount) {
        Map<String, Object> payment = new LinkedHashMap<>();
        payment.put("id", paymentId);
        payment.put("accountId", account.getId());
        payment.put("type", "WITHDRAWAL");
        payment.put("amount", new BigDecimal(amount));
        payment.put("currency", "EUR");
        payment.put("status", "PENDING");
        payment.put("externalReference", null);
        payment.put("reason", null);
        payment.put("createdAt", Instant.now());
        payment.put("updatedAt", null);
        payment.put("version", 0);

        publish(PAYMENT_EVENTS_TOPIC, WITHDRAWAL_REQUESTED, paymentId, eventId, payment);
    }

    private void assertValidatedPayload(String json, Account account, String amount) {
        JsonNode payload = objectMapper.readTree(json);
        assertThat(payload.get("paymentId").asString()).isEqualTo(paymentId.toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(account.getId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo(amount);
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
    }
}
