package com.itplamen.digitalwallet.transfer.unit.consumer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.transfer.consumer.TransferEventConsumer;
import com.itplamen.digitalwallet.transfer.service.TransferService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferEventConsumerAccountsRejectedTest {

    private static final String ACCOUNTS_REJECTED = "AccountsRejected";
    private static final String MISSING_FIELDS_MESSAGE = "AccountsRejected payload must include transferId and reason";

    @Mock
    private TransferService transferService;

    private TransferEventConsumer consumer;
    private UUID eventId;
    private UUID transferId;

    @BeforeEach
    void setUp() {
        consumer = new TransferEventConsumer(JsonMapper.builder().build(), transferService);
        eventId = UUID.randomUUID();
        transferId = UUID.randomUUID();
    }

    @Test
    void failsTheTransferNamedInThePayloadWithTheGivenReason() {
        when(transferService.processAccountsRejected(eventId, transferId, "SOURCE_ACCOUNT_SUSPENDED")).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(ACCOUNTS_REJECTED, """
                {"transferId":"%s","reason":"SOURCE_ACCOUNT_SUSPENDED"}
                """.formatted(transferId)))).verifyComplete();

        verify(transferService).processAccountsRejected(eventId, transferId, "SOURCE_ACCOUNT_SUSPENDED");
    }

    @Test
    void ignoresUnknownPayloadFields() {
        when(transferService.processAccountsRejected(eventId, transferId, "TARGET_ACCOUNT_CLOSED")).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(ACCOUNTS_REJECTED, """
                {"transferId":"%s","reason":"TARGET_ACCOUNT_CLOSED","extra":123}
                """.formatted(transferId)))).verifyComplete();

        verify(transferService).processAccountsRejected(eventId, transferId, "TARGET_ACCOUNT_CLOSED");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"transferId\":\"%s\"}",
            "{\"transferId\":\"%s\",\"reason\":null}",
            "{\"transferId\":\"%s\",\"reason\":\"  \"}"})
    void rejectsAPayloadWithoutAReason(String payloadTemplate) {
        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(ACCOUNTS_REJECTED, payloadTemplate.formatted(transferId))))
                .expectErrorMessage(MISSING_FIELDS_MESSAGE)
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void rejectsAPayloadWithoutATransferId() {
        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(ACCOUNTS_REJECTED, "{\"reason\":\"SOURCE_ACCOUNT_CLOSED\"}")))
                .expectErrorMessage(MISSING_FIELDS_MESSAGE)
                .verify();

        verifyNoInteractions(transferService);
    }

    @ParameterizedTest
    @ValueSource(strings = {"AccountsValidated", "AccountCreated", "PaymentAccountRejected"})
    void ignoresOtherAccountEvents(String eventType) {
        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(eventType, "{\"transferId\":\"" + transferId + "\"}")))
                .verifyComplete();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsOnNullPayload() {
        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(ACCOUNTS_REJECTED, null)))
                .expectErrorMessage("Empty AccountsRejected payload")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsOnBlankPayload() {
        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(ACCOUNTS_REJECTED, " ")))
                .expectErrorMessage("Empty AccountsRejected payload")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsOnInvalidJson() {
        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(ACCOUNTS_REJECTED, "{not json")))
                .expectErrorMessage("Invalid AccountsRejected JSON")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsWhenEventIdHeaderIsMissing() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("account-events", 0, 0L, "key",
                "{\"transferId\":\"" + transferId + "\",\"reason\":\"SOURCE_ACCOUNT_CLOSED\"}");
        record.headers().add(EventHeaders.EVENT_TYPE, ACCOUNTS_REJECTED.getBytes(StandardCharsets.UTF_8));

        StepVerifier.create(consumer.consumeAccountEvent(record))
                .expectErrorMessage("Missing eventId header")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void propagatesTransferServiceFailure() {
        when(transferService.processAccountsRejected(eventId, transferId, "SOURCE_ACCOUNT_CLOSED"))
                .thenReturn(Mono.error(new IllegalStateException("boom")));

        StepVerifier.create(consumer.consumeAccountEvent(accountRecord(ACCOUNTS_REJECTED,
                        "{\"transferId\":\"" + transferId + "\",\"reason\":\"SOURCE_ACCOUNT_CLOSED\"}")))
                .expectErrorMessage("boom")
                .verify();
    }

    private ConsumerRecord<String, String> accountRecord(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("account-events", 0, 0L, transferId.toString(), payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
