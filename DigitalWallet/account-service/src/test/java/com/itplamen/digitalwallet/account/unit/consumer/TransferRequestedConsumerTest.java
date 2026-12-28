package com.itplamen.digitalwallet.account.unit.consumer;

import com.itplamen.digitalwallet.account.consumer.TransferRequestedConsumer;
import com.itplamen.digitalwallet.contracts.transfer.TransferRequestedEvent;
import com.itplamen.digitalwallet.account.service.TransferRequestConsumerService;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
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
class TransferRequestedConsumerTest {

    private static final String TRANSFER_REQUESTED = "TransferRequested";
    private static final String TRANSFER_COMPLETED = "TransferCompleted";

    @Mock
    private TransferRequestConsumerService transferRequestConsumerService;

    private TransferRequestedConsumer consumer;
    private UUID eventId;

    @BeforeEach
    void setUp() {
        consumer = new TransferRequestedConsumer(transferRequestConsumerService);
        consumer.setObjectMapper(JsonMapper.builder().build());
        eventId = UUID.randomUUID();
    }

    @Test
    void handsTransferRequestedEventWithItsEventIdToTheService() {
        UUID transferId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        UUID targetId = UUID.randomUUID();
        String payload = """
                {"id":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR",
                 "status":"PENDING","createdAt":"2026-12-27T10:00:00Z","version":0}
                """.formatted(transferId, sourceId, targetId);
        TransferRequestedEvent expected = new TransferRequestedEvent(transferId, sourceId, targetId, new BigDecimal("25.50"), "EUR");
        when(transferRequestConsumerService.handle(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record(TRANSFER_REQUESTED, payload))).verifyComplete();

        verify(transferRequestConsumerService).handle(eventId, expected);
    }

    @Test
    void ignoresOtherTransferEvents() {
        StepVerifier.create(consumer.consume(record(TRANSFER_COMPLETED, "{}"))).verifyComplete();

        verify(transferRequestConsumerService, never()).handle(any(), any());
    }

    @Test
    void failsWhenPayloadHasNoTransferId() {
        StepVerifier.create(consumer.consume(record(TRANSFER_REQUESTED, "{\"currency\":\"EUR\"}")))
                .expectErrorMessage(TRANSFER_REQUESTED + " payload has no ID")
                .verify();

        verify(transferRequestConsumerService, never()).handle(any(), any());
    }

    @Test
    void failsOnBlankPayload() {
        StepVerifier.create(consumer.consume(record(TRANSFER_REQUESTED, " ")))
                .expectErrorMessage("Empty " + TRANSFER_REQUESTED + " payload")
                .verify();
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("transfer-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
