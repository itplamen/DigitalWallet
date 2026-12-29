package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.dto.PaymentRequest;
import com.itplamen.digitalwallet.paymentservice.dto.DepositResponse;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.mapper.PaymentMapperImpl;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.paymentservice.service.PaymentService;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOperation;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOutcome;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentResult;
import com.itplamen.digitalwallet.platform.idempotency.service.IdempotentExecutor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentServiceDepositTest {

    private static final String IDEMPOTENCY_KEY = "key-1";

    @Mock
    private PaymentRepository paymentRepository;
    @Mock
    private PaymentEventOutboxService paymentEventOutboxService;
    @Mock
    private IdempotentExecutor idempotentExecutor;

    private PaymentService paymentService;
    private UUID paymentId;

    @BeforeEach
    void setUp() {
        paymentService = new PaymentService(
                idempotentExecutor, paymentRepository, new PaymentMapperImpl(), paymentEventOutboxService);
        paymentId = UUID.randomUUID();

        lenient().when(idempotentExecutor.execute(eq(IDEMPOTENCY_KEY), any(IdempotentOperation.class)))
                .thenAnswer(invocation -> runAction(invocation.getArgument(1)));
        lenient().when(paymentRepository.save(any(Payment.class))).thenAnswer(invocation -> {
            Payment payment = invocation.getArgument(0);
            payment.setId(paymentId);
            return Mono.just(payment);
        });
        lenient().when(paymentEventOutboxService.saveDepositRequested(any(Payment.class))).thenReturn(Mono.empty());
    }

    @Test
    void createsPendingDepositAndRespondsWithCreated() {
        PaymentRequest request = request(new BigDecimal("10.50"), "EUR");

        StepVerifier.create(paymentService.createDeposit(IDEMPOTENCY_KEY, request))
                .assertNext(result -> {
                    assertThat(result.responseStatus()).isEqualTo(201);
                    assertThat(result.response()).isEqualTo(new DepositResponse(paymentId, PaymentStatus.PENDING));
                })
                .verifyComplete();

        Payment saved = savedPayment();
        assertThat(saved.getType()).isEqualTo(PaymentType.DEPOSIT);
        assertThat(saved.getStatus()).isEqualTo(PaymentStatus.PENDING);
        assertThat(saved.getAccountId()).isEqualTo(request.accountId());
        assertThat(saved.getAmount()).isEqualByComparingTo("10.50");
        assertThat(saved.getCurrency()).isEqualTo("EUR");
        assertThat(saved.getCreatedAt()).isNotNull();
    }

    @Test
    void writesDepositRequestedToTheOutboxAfterSavingThePayment() {
        StepVerifier.create(paymentService.createDeposit(IDEMPOTENCY_KEY, request(BigDecimal.TEN, "EUR")))
                .expectNextCount(1)
                .verifyComplete();

        Payment saved = savedPayment();
        InOrder inOrder = inOrder(paymentRepository, paymentEventOutboxService);
        inOrder.verify(paymentRepository).save(any(Payment.class));
        inOrder.verify(paymentEventOutboxService).saveDepositRequested(saved);
        verify(paymentEventOutboxService, never()).saveWithdrawalRequested(any());
    }

    @Test
    void normalizesTheRequestBeforeHandingItToTheExecutor() {
        StepVerifier.create(paymentService.createDeposit(IDEMPOTENCY_KEY, request(new BigDecimal("10.500"), "eur")))
                .expectNextCount(1)
                .verifyComplete();

        ArgumentCaptor<IdempotentOperation<PaymentRequest, DepositResponse>> captor =
                ArgumentCaptor.forClass(IdempotentOperation.class);
        verify(idempotentExecutor).execute(eq(IDEMPOTENCY_KEY), captor.capture());
        IdempotentOperation<PaymentRequest, DepositResponse> operation = captor.getValue();
        assertThat(operation.request().amount()).isEqualTo(new BigDecimal("10.5"));
        assertThat(operation.request().currency()).isEqualTo("EUR");
        assertThat(operation.responseStatus()).isEqualTo(201);
        assertThat(operation.responseType()).isEqualTo(DepositResponse.class);
    }

    @Test
    void propagatesFailureWhenTheOutboxWriteFails() {
        when(paymentEventOutboxService.saveDepositRequested(any(Payment.class)))
                .thenReturn(Mono.error(new IllegalStateException("outbox failed")));

        StepVerifier.create(paymentService.createDeposit(IDEMPOTENCY_KEY, request(BigDecimal.TEN, "EUR")))
                .expectErrorMessage("outbox failed")
                .verify();
    }

    private PaymentRequest request(BigDecimal amount, String currency) {
        return new PaymentRequest(UUID.randomUUID(), amount, currency);
    }

    private Payment savedPayment() {
        ArgumentCaptor<Payment> captor = ArgumentCaptor.forClass(Payment.class);
        verify(paymentRepository).save(captor.capture());
        return captor.getValue();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Mono<IdempotentResult<?>> runAction(IdempotentOperation operation) {
        return ((Mono<IdempotentOutcome<?>>) operation.action().get())
                .map(outcome -> new IdempotentResult<>(outcome.response(), operation.responseStatus()));
    }
}
