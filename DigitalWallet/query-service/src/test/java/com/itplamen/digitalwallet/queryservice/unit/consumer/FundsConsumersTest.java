package com.itplamen.digitalwallet.queryservice.unit.consumer;

import com.itplamen.digitalwallet.contracts.wallet.WalletFundsEvent;
import com.itplamen.digitalwallet.queryservice.consumer.FundsCapturedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.FundsReleasedConsumer;
import com.itplamen.digitalwallet.queryservice.consumer.FundsReservedConsumer;
import com.itplamen.digitalwallet.queryservice.service.WalletFundsConsumerService;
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
import java.time.Instant;
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FundsConsumersTest {

    @Mock
    private WalletFundsConsumerService service;

    private final UUID eventId = UUID.randomUUID();
    private final WalletFundsEvent event = new WalletFundsEvent(
            UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("25.50"), "EUR",
            4, new BigDecimal("74.50"), Instant.parse("2026-01-01T10:00:00Z"));

    private FundsReservedConsumer reservedConsumer;
    private FundsCapturedConsumer capturedConsumer;
    private FundsReleasedConsumer releasedConsumer;

    @BeforeEach
    void setUp() {
        JsonMapper jsonMapper = JsonMapper.builder().build();
        reservedConsumer = new FundsReservedConsumer(service);
        reservedConsumer.setObjectMapper(jsonMapper);
        capturedConsumer = new FundsCapturedConsumer(service);
        capturedConsumer.setObjectMapper(jsonMapper);
        releasedConsumer = new FundsReleasedConsumer(service);
        releasedConsumer.setObjectMapper(jsonMapper);
    }

    @Test
    void handlesFundsReserved() {
        when(service.handleReserved(eventId, event)).thenReturn(Mono.empty());

        StepVerifier.create(reservedConsumer.consume(record("FundsReserved", payload()))).verifyComplete();

        verify(service).handleReserved(eventId, event);
    }

    @Test
    void handlesFundsCaptured() {
        when(service.handleCaptured(eventId, event)).thenReturn(Mono.empty());

        StepVerifier.create(capturedConsumer.consume(record("FundsCaptured", payload()))).verifyComplete();

        verify(service).handleCaptured(eventId, event);
    }

    @Test
    void handlesFundsReleased() {
        when(service.handleReleased(eventId, event)).thenReturn(Mono.empty());

        StepVerifier.create(releasedConsumer.consume(record("FundsReleased", payload()))).verifyComplete();

        verify(service).handleReleased(eventId, event);
    }

    @Test
    void ignoresOtherWalletEventTypes() {
        StepVerifier.create(reservedConsumer.consume(record("FundsReservationFailed", "{}"))).verifyComplete();
        StepVerifier.create(capturedConsumer.consume(record("FundsReleased", payload()))).verifyComplete();
        StepVerifier.create(releasedConsumer.consume(record("WalletCredited", "{}"))).verifyComplete();

        verifyNoInteractions(service);
    }

    @Test
    void rejectsAnEventWithoutAPaymentIdOrAWalletId() {
        StepVerifier.create(reservedConsumer.consume(record("FundsReserved", payload().replace("paymentId", "unknown"))))
                .expectErrorMessage("FundsReserved payload has no ID").verify();
        StepVerifier.create(capturedConsumer.consume(record("FundsCaptured", payload().replace("walletId", "unknown"))))
                .expectErrorMessage("FundsCaptured payload has no ID").verify();

        verifyNoInteractions(service);
    }

    private String payload() {
        return """
                {"paymentId":"%s","walletId":"%s","accountId":"%s","amount":25.50,"currency":"EUR",
                "walletVersion":4,"balanceAfter":74.50,"occurredAt":"2026-01-01T10:00:00Z"}
                """.formatted(event.paymentId(), event.walletId(), event.accountId());
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        return ConsumerRecords.record("wallet-events", eventType, eventId, payload);
    }
}
