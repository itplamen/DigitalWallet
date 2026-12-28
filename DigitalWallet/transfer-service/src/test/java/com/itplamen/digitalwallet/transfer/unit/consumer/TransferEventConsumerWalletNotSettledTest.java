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
class TransferEventConsumerWalletNotSettledTest {

    private static final String WALLET_TRANSFER_NOT_SETTLED = "WalletTransferNotSettled";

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
        when(transferService.processWalletTransferNotSettled(eventId, transferId, "INSUFFICIENT_FUNDS")).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consumeWalletEvent(walletRecord("""
                {"transferId":"%s","status":"NOT_SETTLED","reason":"INSUFFICIENT_FUNDS"}
                """.formatted(transferId)))).verifyComplete();

        verify(transferService).processWalletTransferNotSettled(eventId, transferId, "INSUFFICIENT_FUNDS");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"transferId\":\"%s\",\"status\":\"NOT_SETTLED\"}",
            "{\"transferId\":\"%s\",\"status\":\"NOT_SETTLED\",\"reason\":null}",
            "{\"transferId\":\"%s\",\"status\":\"NOT_SETTLED\",\"reason\":\"  \"}"})
    void rejectsAPayloadWithoutAReason(String payloadTemplate) {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord(payloadTemplate.formatted(transferId))))
                .expectErrorMessage("WalletTransferNotSettled payload must include transferId and reason")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void rejectsAPayloadWithoutATransferId() {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord("{\"status\":\"NOT_SETTLED\",\"reason\":\"INSUFFICIENT_FUNDS\"}")))
                .expectErrorMessage("WalletTransferNotSettled payload must include transferId and reason")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsOnBlankPayload() {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord(" ")))
                .expectErrorMessage("Empty WalletTransferNotSettled payload")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsOnNullPayload() {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord(null)))
                .expectErrorMessage("Empty WalletTransferNotSettled payload")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsOnInvalidJson() {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord("{not json")))
                .expectErrorMessage("Invalid WalletTransferNotSettled JSON")
                .verify();

        verifyNoInteractions(transferService);
    }

    private ConsumerRecord<String, String> walletRecord(String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("wallet-events", 0, 0L, transferId.toString(), payload);
        record.headers().add(EventHeaders.EVENT_TYPE, WALLET_TRANSFER_NOT_SETTLED.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
