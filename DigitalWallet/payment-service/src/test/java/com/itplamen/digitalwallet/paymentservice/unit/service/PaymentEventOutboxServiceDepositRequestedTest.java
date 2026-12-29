package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentEventOutboxServiceDepositRequestedTest {

    private final ObjectMapper objectMapper = JsonMapper.builder().build();

    @Mock
    private OutboxMessageRepository outboxMessageRepository;

    @Test
    void storesUnpublishedDepositRequestedEventKeyedByThePayment() {
        PaymentEventOutboxService service = new PaymentEventOutboxService(
                new OutboxMessageWriter(objectMapper, outboxMessageRepository));
        Payment payment = Payment.builder()
                .id(UUID.randomUUID())
                .accountId(UUID.randomUUID())
                .type(PaymentType.DEPOSIT)
                .amount(new BigDecimal("12.5"))
                .currency("EUR")
                .status(PaymentStatus.PENDING)
                .createdAt(Instant.now())
                .build();
        when(outboxMessageRepository.save(any(OutboxMessage.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(service.saveDepositRequested(payment)).verifyComplete();

        ArgumentCaptor<OutboxMessage> captor = ArgumentCaptor.forClass(OutboxMessage.class);
        verify(outboxMessageRepository).save(captor.capture());
        OutboxMessage message = captor.getValue();
        assertThat(message.getAggregateType()).isEqualTo("Payment");
        assertThat(message.getAggregateId()).isEqualTo(payment.getId().toString());
        assertThat(message.getEventType()).isEqualTo("DepositRequested");
        assertThat(message.getPublishedAt()).isNull();
        assertThat(message.getCreatedAt()).isNotNull();

        JsonNode payload = objectMapper.readTree(message.getPayload().asString());
        assertThat(payload.get("id").asString()).isEqualTo(payment.getId().toString());
        assertThat(payload.get("accountId").asString()).isEqualTo(payment.getAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("12.5");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(payload.propertyNames()).containsExactlyInAnyOrder("id", "accountId", "amount", "currency");
    }
}
