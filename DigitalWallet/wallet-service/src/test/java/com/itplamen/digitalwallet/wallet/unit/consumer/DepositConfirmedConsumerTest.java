package com.itplamen.digitalwallet.wallet.unit.consumer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.wallet.consumer.DepositConfirmedConsumer;
import com.itplamen.digitalwallet.wallet.event.DepositConfirmedEvent;
import com.itplamen.digitalwallet.wallet.service.DepositCreditService;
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

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DepositConfirmedConsumerTest {

    @Mock
    private DepositCreditService depositCreditService;

    private DepositConfirmedConsumer consumer;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new DepositConfirmedConsumer(depositCreditService);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void handsTheValidatedEventWithItsEventIdToTheService() {
        UUID accountId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        String payload = """
                {"paymentId":"%s","accountId":"%s","amount":25.50,"currency":"EUR"}
                """.formatted(paymentId, accountId);
        DepositConfirmedEvent expected =
                new DepositConfirmedEvent(paymentId, accountId, new BigDecimal("25.50"), "EUR");
        when(depositCreditService.creditWallet(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record("DepositConfirmed", payload))).verifyComplete();

        verify(depositCreditService).creditWallet(eventId, expected);
    }

    @Test
    void ignoresOtherPaymentEvents() {
        StepVerifier.create(consumer.consume(record("DepositCompleted", "{}"))).verifyComplete();

        verifyNoInteractions(depositCreditService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("payment-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
