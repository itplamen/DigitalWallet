package com.itplamen.digitalwallet.wallet.unit.consumer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.wallet.consumer.AccountsValidatedConsumer;
import com.itplamen.digitalwallet.wallet.service.WalletService;
import com.itplamen.digitalwallet.wallet.service.WalletService.TransferEventPayload;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AccountsValidatedConsumerTest {

    private static final String ACCOUNTS_VALIDATED = "AccountsValidated";

    @Mock
    private WalletService walletService;

    private AccountsValidatedConsumer consumer;
    private UUID eventId;

    @BeforeEach
    void setUp() {
        consumer = new AccountsValidatedConsumer(walletService);
        consumer.setObjectMapper(JsonMapper.builder().build());
        eventId = UUID.randomUUID();
    }

    @Test
    void handsAccountsValidatedPayloadWithItsEventIdToTheWalletService() {
        UUID transferId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        UUID targetId = UUID.randomUUID();
        String payload = """
                {"id":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(transferId, sourceId, targetId);
        TransferEventPayload expected = new TransferEventPayload(transferId, sourceId, targetId, new BigDecimal("25.50"), "EUR");
        when(walletService.processAccountsValidated(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record(ACCOUNTS_VALIDATED, payload))).verifyComplete();

        verify(walletService).processAccountsValidated(eventId, expected);
    }

    @Test
    void ignoresUnknownPayloadFields() {
        UUID transferId = UUID.randomUUID();
        String payload = """
                {"id":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":1,"currency":"EUR","extra":true}
                """.formatted(transferId, UUID.randomUUID(), UUID.randomUUID());
        when(walletService.processAccountsValidated(any(), any())).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record(ACCOUNTS_VALIDATED, payload))).verifyComplete();

        verify(walletService).processAccountsValidated(any(), any());
    }

    @Test
    void ignoresOtherAccountEvents() {
        StepVerifier.create(consumer.consume(record("AccountsRejected", "{}"))).verifyComplete();
        StepVerifier.create(consumer.consume(record("AccountCreated", "{}"))).verifyComplete();

        verify(walletService, never()).processAccountsValidated(any(), any());
    }

    @Test
    void failsOnBlankPayload() {
        StepVerifier.create(consumer.consume(record(ACCOUNTS_VALIDATED, " ")))
                .expectErrorMessage("Empty AccountsValidated payload")
                .verify();

        verify(walletService, never()).processAccountsValidated(any(), any());
    }

    @Test
    void failsOnInvalidJson() {
        StepVerifier.create(consumer.consume(record(ACCOUNTS_VALIDATED, "{not json")))
                .expectErrorMessage("Invalid AccountsValidated JSON")
                .verify();

        verify(walletService, never()).processAccountsValidated(any(), any());
    }

    @Test
    void propagatesWalletServiceFailure() {
        when(walletService.processAccountsValidated(any(), any())).thenReturn(Mono.error(new IllegalStateException("boom")));
        String payload = """
                {"id":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":1,"currency":"EUR"}
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        StepVerifier.create(consumer.consume(record(ACCOUNTS_VALIDATED, payload)))
                .expectErrorMessage("boom")
                .verify();
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("account-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
