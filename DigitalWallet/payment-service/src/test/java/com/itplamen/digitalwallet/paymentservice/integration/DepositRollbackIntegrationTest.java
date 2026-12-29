package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.platform.idempotency.repository.IdempotencyKeyRepository;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;

class DepositRollbackIntegrationTest extends AbstractDepositIntegrationTest {

    @MockitoSpyBean
    private PaymentEventOutboxService paymentEventOutboxService;
    @MockitoSpyBean
    private IdempotencyKeyRepository idempotencyKeys;

    @Test
    void rollsBackThePaymentWhenTheOutboxWriteFails() {
        failTheOutboxWrite();

        postDeposit("10", "EUR").expectStatus().is5xxServerError();

        assertNothingPersisted();
    }

    @Test
    void rollsBackThePaymentAndOutboxEventWhenTheIdempotencyKeyWriteFails() {
        doReturn(Mono.error(new IllegalStateException("idempotency failed")))
                .when(idempotencyKeys).create(any(), any(), any(), any(), any(), any(), any());

        postDeposit("10", "EUR").expectStatus().is5xxServerError();

        assertNothingPersisted();
    }

    @Test
    void acceptsARetryWithTheSameKeyAfterARolledBackAttempt() {
        failTheOutboxWrite();
        postDeposit("10", "EUR").expectStatus().is5xxServerError();
        Mockito.reset(paymentEventOutboxService);

        postDeposit("10", "EUR").expectStatus().isCreated();

        assertThat(payments()).hasSize(1);
        assertThat(outboxMessages()).hasSize(1);
        assertThat(storedIdempotencyKey()).isNotNull();
    }

    private void failTheOutboxWrite() {
        doReturn(Mono.error(new IllegalStateException("outbox failed")))
                .when(paymentEventOutboxService).saveDepositRequested(any());
    }

    private void assertNothingPersisted() {
        assertThat(payments()).isEmpty();
        assertThat(outboxMessages()).isEmpty();
        assertThat(storedIdempotencyKey()).isNull();
    }
}
