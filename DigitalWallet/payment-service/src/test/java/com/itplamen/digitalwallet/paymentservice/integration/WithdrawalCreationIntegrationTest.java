package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.dto.WithdrawalResponse;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.platform.idempotency.entity.IdempotencyKey;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WithdrawalCreationIntegrationTest extends AbstractWithdrawalIntegrationTest {

    @Test
    void storesPendingPaymentOutboxEventAndIdempotencyKeyAndReturnsCreated() {
        WithdrawalResponse response = createWithdrawal("10.500", "eur");

        assertThat(response.status()).isEqualTo(PaymentStatus.PENDING);
        assertThat(payments()).hasSize(1);
        Payment payment = payments().getFirst();
        assertThat(payment.getId()).isEqualTo(response.withdrawalId());
        assertThat(payment.getType()).isEqualTo(PaymentType.WITHDRAWAL);
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.PENDING);
        assertThat(payment.getAmount()).isEqualByComparingTo("10.5");
        assertThat(payment.getCurrency()).isEqualTo("EUR");
        assertThat(payment.getCreatedAt()).isNotNull();

        assertThat(outboxMessages()).hasSize(1);
        OutboxMessage message = outboxMessages().getFirst();
        assertThat(message.getAggregateId()).isEqualTo(response.withdrawalId().toString());
        assertThat(message.getEventType()).isEqualTo("WithdrawalRequested");

        IdempotencyKey key = storedIdempotencyKey();
        assertThat(key.getResourceId()).isEqualTo(response.withdrawalId());
        assertThat(key.getResponseStatus()).isEqualTo(201);
    }

    @Test
    void replaysTheStoredResponseForARepeatedRequest() {
        WithdrawalResponse first = createWithdrawal("10", "EUR");

        WithdrawalResponse second = createWithdrawal("10.00", "eur");

        assertThat(second).isEqualTo(first);
        assertThat(payments()).hasSize(1);
        assertThat(outboxMessages()).hasSize(1);
    }

    @Test
    void rejectsTheSameKeyWithADifferentRequest() {
        createWithdrawal("10", "EUR");

        postWithdrawal("11", "EUR").expectStatus().isEqualTo(409);

        assertThat(payments()).hasSize(1);
        assertThat(outboxMessages()).hasSize(1);
    }

    @Test
    void createsASingleWithdrawalForConcurrentRequestsWithTheSameKey() {
        List<WithdrawalResponse> responses = Flux.range(0, 8)
                .flatMap(attempt -> Mono.fromCallable(() -> createWithdrawal("10", "EUR"))
                        .subscribeOn(Schedulers.boundedElastic()), 8)
                .collectList()
                .block();

        assertThat(responses).hasSize(8).containsOnly(responses.getFirst());
        assertThat(payments()).hasSize(1);
        assertThat(outboxMessages()).hasSize(1);
    }

    private WithdrawalResponse createWithdrawal(String amount, String currency) {
        return postWithdrawal(amount, currency)
                .expectStatus().isCreated()
                .expectBody(WithdrawalResponse.class)
                .returnResult().getResponseBody();
    }
}
