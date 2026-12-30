package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentEventOutboxServiceDepositOutcomeTest {

    private static final String REASON = "AMOUNT_LIMIT_EXCEEDED";

    private final ObjectMapper objectMapper = JsonMapper.builder().build();

    @Mock
    private OutboxMessageRepository outboxMessageRepository;

    @ParameterizedTest(name = "{0}")
    @MethodSource("depositEvents")
    void storesAnUnpublishedEventKeyedByThePayment(
            String eventType, String reason, BiFunction<PaymentEventOutboxService, Payment, Mono<Void>> saveEvent) {
        PaymentEventOutboxService service = new PaymentEventOutboxService(
                new OutboxMessageWriter(objectMapper, outboxMessageRepository));
        Payment payment = Payment.builder()
                .id(UUID.randomUUID())
                .accountId(UUID.randomUUID())
                .amount(new BigDecimal("12.5"))
                .currency("EUR")
                .reason(REASON)
                .build();
        when(outboxMessageRepository.save(any(OutboxMessage.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(saveEvent.apply(service, payment)).verifyComplete();

        ArgumentCaptor<OutboxMessage> captor = ArgumentCaptor.forClass(OutboxMessage.class);
        verify(outboxMessageRepository).save(captor.capture());
        OutboxMessage message = captor.getValue();
        assertThat(message.getAggregateType()).isEqualTo("Payment");
        assertThat(message.getAggregateId()).isEqualTo(payment.getId().toString());
        assertThat(message.getEventType()).isEqualTo(eventType);
        assertThat(message.getPublishedAt()).isNull();

        JsonNode payload = objectMapper.readTree(message.getPayload().asString());
        assertThat(payload.get("paymentId").asString()).isEqualTo(payment.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(payment.getAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("12.5");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(payload.path("reason").asString(null)).isEqualTo(reason);
    }

    private static Stream<Arguments> depositEvents() {
        BiFunction<PaymentEventOutboxService, Payment, Mono<Void>> depositConfirmed =
                PaymentEventOutboxService::saveDepositConfirmed;
        BiFunction<PaymentEventOutboxService, Payment, Mono<Void>> depositCompleted =
                PaymentEventOutboxService::saveDepositCompleted;
        BiFunction<PaymentEventOutboxService, Payment, Mono<Void>> depositFailed =
                PaymentEventOutboxService::saveDepositFailed;
        return Stream.of(
                Arguments.of("DepositConfirmed", null, depositConfirmed),
                Arguments.of("DepositCompleted", null, depositCompleted),
                Arguments.of("DepositFailed", REASON, depositFailed));
    }
}
