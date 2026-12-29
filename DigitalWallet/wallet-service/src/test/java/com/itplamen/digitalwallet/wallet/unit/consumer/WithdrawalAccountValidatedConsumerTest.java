package com.itplamen.digitalwallet.wallet.unit.consumer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import com.itplamen.digitalwallet.wallet.consumer.WithdrawalAccountValidatedConsumer;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.service.WithdrawalReservationService;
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
class WithdrawalAccountValidatedConsumerTest {

    @Mock
    private WithdrawalReservationService withdrawalReservationService;

    private WithdrawalAccountValidatedConsumer consumer;
    private final UUID eventId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        consumer = new WithdrawalAccountValidatedConsumer(withdrawalReservationService);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void handsTheValidatedEventWithItsEventIdToTheService() {
        UUID accountId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        String payload = """
                {"accountId":"%s","amount":25.50,"currency":"EUR","paymentId":"%s"}
                """.formatted(accountId, paymentId);
        PaymentAccountValidatedEvent expected =
                new PaymentAccountValidatedEvent(accountId, new BigDecimal("25.50"), "EUR", paymentId);
        when(withdrawalReservationService.reserveFunds(eventId, expected)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume(record("WithdrawalAccountValidated", payload))).verifyComplete();

        verify(withdrawalReservationService).reserveFunds(eventId, expected);
    }

    @Test
    void ignoresOtherAccountEvents() {
        StepVerifier.create(consumer.consume(record("DepositAccountValidated", "{}"))).verifyComplete();

        verifyNoInteractions(withdrawalReservationService);
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("account-events", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
