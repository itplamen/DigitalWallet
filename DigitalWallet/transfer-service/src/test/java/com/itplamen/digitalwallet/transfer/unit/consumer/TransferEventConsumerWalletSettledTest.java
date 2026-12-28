package com.itplamen.digitalwallet.transfer.unit.consumer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.transfer.consumer.TransferEventConsumer;
import com.itplamen.digitalwallet.transfer.service.TransferService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferEventConsumerWalletSettledTest {

    private static final String WALLET_TRANSFER_SETTLED = "WalletTransferSettled";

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
    void completesTheTransferNamedInTheWalletTransferSettledPayload() {
        when(transferService.processWalletTransferSettled(eventId, transferId)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consumeWalletEvent(
                walletRecord(WALLET_TRANSFER_SETTLED, """
                        {"transferId":"%s","status":"COMPLETED","reason":null}
                        """.formatted(transferId)))).verifyComplete();

        verify(transferService).processWalletTransferSettled(eventId, transferId);
    }

    @Test
    void ignoresUnknownPayloadFields() {
        when(transferService.processWalletTransferSettled(eventId, transferId)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consumeWalletEvent(
                walletRecord(WALLET_TRANSFER_SETTLED, """
                        {"transferId":"%s","status":"COMPLETED","reason":null,"extra":123}
                        """.formatted(transferId)))).verifyComplete();

        verify(transferService).processWalletTransferSettled(eventId, transferId);
    }

    @Test
    void doesNotCompleteTransfersForWalletDebitedAndWalletCreditedEvents() {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord("WalletDebited", "{\"transferId\":\"" + transferId + "\"}")))
                .verifyComplete();
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord("WalletCredited", "{\"transferId\":\"" + transferId + "\"}")))
                .verifyComplete();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsOnBlankPayload() {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord(WALLET_TRANSFER_SETTLED, " ")))
                .expectErrorMessage("Empty wallet event payload")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsOnInvalidJson() {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord(WALLET_TRANSFER_SETTLED, "{not json")))
                .expectErrorMessage("Invalid wallet event JSON")
                .verify();

        verifyNoInteractions(transferService);
    }

    @Test
    void failsWhenPayloadHasNoTransferId() {
        StepVerifier.create(consumer.consumeWalletEvent(walletRecord(WALLET_TRANSFER_SETTLED, "{\"status\":\"COMPLETED\"}")))
                .expectErrorMessage("Missing transfer ID in wallet event")
                .verify();

        verify(transferService, never()).processWalletTransferSettled(any(), any());
    }

    @Test
    void failsWhenEventIdHeaderIsMissing() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("wallet-events", 0, 0L, "key",
                "{\"transferId\":\"" + transferId + "\"}");
        record.headers().add(EventHeaders.EVENT_TYPE, WALLET_TRANSFER_SETTLED.getBytes(StandardCharsets.UTF_8));

        StepVerifier.create(consumer.consumeWalletEvent(record))
                .expectErrorMessage("Missing eventId header")
                .verify();
    }

    @Test
    void propagatesTransferServiceFailure() {
        when(transferService.processWalletTransferSettled(eventId, transferId))
                .thenReturn(Mono.error(new IllegalStateException("boom")));

        StepVerifier.create(consumer.consumeWalletEvent(
                        walletRecord(WALLET_TRANSFER_SETTLED, "{\"transferId\":\"" + transferId + "\"}")))
                .expectErrorMessage("boom")
                .verify();
    }

    private ConsumerRecord<String, String> walletRecord(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("wallet-events", 0, 0L, transferId.toString(), payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
