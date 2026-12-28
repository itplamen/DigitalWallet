package com.itplamen.digitalwallet.queryservice.unit.consumer;

import com.itplamen.digitalwallet.contracts.transfer.TransferFailedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferRequestedEvent;
import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.queryservice.consumer.TransferFailedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.TransferRequestedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.WalletCreditedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.WalletDebitedConsumer;
import com.itplamen.digitalwallet.queryservice.service.TransferConsumerService;
import com.itplamen.digitalwallet.queryservice.service.WalletMovementConsumerService;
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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class QueryEventConsumersTest {

    @Mock
    private TransferConsumerService transferService;
    @Mock
    private WalletMovementConsumerService walletMovementService;

    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private final UUID eventId = UUID.randomUUID();
    private final UUID id = UUID.randomUUID();

    private TransferRequestedConsumer transferRequestedConsumer;
    private TransferFailedConsumer transferFailedConsumer;
    private WalletDebitedConsumer walletDebitedConsumer;
    private WalletCreditedConsumer walletCreditedConsumer;

    @BeforeEach
    void setUp() {
        transferRequestedConsumer = new TransferRequestedConsumer(transferService);
        transferRequestedConsumer.setObjectMapper(jsonMapper);
        transferFailedConsumer = new TransferFailedConsumer(transferService);
        transferFailedConsumer.setObjectMapper(jsonMapper);
        walletDebitedConsumer = new WalletDebitedConsumer(walletMovementService);
        walletDebitedConsumer.setObjectMapper(jsonMapper);
        walletCreditedConsumer = new WalletCreditedConsumer(walletMovementService);
        walletCreditedConsumer.setObjectMapper(jsonMapper);
    }

    @Test
    void handlesTransferRequested() {
        when(transferService.handleRequested(any(), any())).thenReturn(Mono.empty());

        StepVerifier.create(transferRequestedConsumer.consume(record("transfer-events", "TransferRequested", """
                {"id":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(id, UUID.randomUUID(), UUID.randomUUID())))).verifyComplete();

        verify(transferService).handleRequested(org.mockito.ArgumentMatchers.eq(eventId),
                org.mockito.ArgumentMatchers.<TransferRequestedEvent>argThat(event -> id.equals(event.id())));
    }

    @Test
    void handlesTransferFailedWithItsReason() {
        when(transferService.handleFailed(any(), any())).thenReturn(Mono.empty());

        StepVerifier.create(transferFailedConsumer.consume(record("transfer-events", "TransferFailed", """
                {"transferId":"%s","sourceAccountId":"%s","targetAccountId":"%s","amount":25.50,"currency":"EUR","reason":"INSUFFICIENT_FUNDS"}
                """.formatted(id, UUID.randomUUID(), UUID.randomUUID())))).verifyComplete();

        verify(transferService).handleFailed(org.mockito.ArgumentMatchers.eq(eventId),
                org.mockito.ArgumentMatchers.<TransferFailedEvent>argThat(event ->
                        id.equals(event.transferId()) && "INSUFFICIENT_FUNDS".equals(event.reason())));
    }

    @Test
    void routesWalletDebitedToTheDebitHandler() {
        when(walletMovementService.handleDebited(any(), any())).thenReturn(Mono.empty());

        StepVerifier.create(walletDebitedConsumer.consume(record("wallet-events", "WalletDebited", walletPayload()))).verifyComplete();

        verify(walletMovementService).handleDebited(org.mockito.ArgumentMatchers.eq(eventId),
                org.mockito.ArgumentMatchers.<WalletMovementEvent>argThat(event ->
                        id.equals(event.walletId()) && event.walletVersion() == 7));
    }

    @Test
    void routesWalletCreditedToTheCreditHandler() {
        when(walletMovementService.handleCredited(any(), any())).thenReturn(Mono.empty());

        StepVerifier.create(walletCreditedConsumer.consume(record("wallet-events", "WalletCredited", walletPayload()))).verifyComplete();

        verify(walletMovementService).handleCredited(org.mockito.ArgumentMatchers.eq(eventId), any(WalletMovementEvent.class));
    }

    @Test
    void ignoresOtherEventTypes() {
        StepVerifier.create(walletDebitedConsumer.consume(record("wallet-events", "WalletCredited", walletPayload()))).verifyComplete();
        StepVerifier.create(transferFailedConsumer.consume(record("transfer-events", "TransferRequested", "{}"))).verifyComplete();

        verifyNoInteractions(walletMovementService, transferService);
    }

    @Test
    void rejectsAWalletEventWithoutAWalletId() {
        StepVerifier.create(walletCreditedConsumer.consume(record("wallet-events", "WalletCredited", """
                {"amount":25.50,"currency":"EUR","walletVersion":1}
                """))).expectError(IllegalArgumentException.class).verify();

        verifyNoInteractions(walletMovementService);
    }

    @Test
    void rejectsAnInvalidPayload() {
        StepVerifier.create(transferRequestedConsumer.consume(record("transfer-events", "TransferRequested", "not json")))
                .expectError(IllegalArgumentException.class).verify();

        verifyNoInteractions(transferService);
    }

    private String walletPayload() {
        return """
                {"transferId":"%s","walletId":"%s","accountId":"%s","counterpartyAccountId":"%s","amount":25.50,"currency":"EUR",
                "walletVersion":7,"balanceAfter":74.50,"occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(UUID.randomUUID(), id, UUID.randomUUID(), UUID.randomUUID());
    }

    private ConsumerRecord<String, String> record(String topic, String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(topic, 0, 0L, id.toString(), payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
