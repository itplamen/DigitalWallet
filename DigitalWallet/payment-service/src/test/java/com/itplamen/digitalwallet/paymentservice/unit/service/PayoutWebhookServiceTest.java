package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.dto.PayoutFailedWebhookRequest;
import com.itplamen.digitalwallet.paymentservice.dto.PayoutSucceededWebhookRequest;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.paymentservice.service.PayoutWebhookService;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PayoutWebhookServiceTest {

    private static final String SUCCEEDED_CONSUMER = "payment-payout-succeeded-webhook";
    private static final String FAILED_CONSUMER = "payment-payout-failed-webhook";
    private static final String REASON = "AMOUNT_LIMIT_EXCEEDED";

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private PaymentRepository paymentRepository;
    @Mock
    private PaymentEventOutboxService paymentEventOutboxService;

    @InjectMocks
    private PayoutWebhookService service;

    private final UUID payoutId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();

    @Test
    void storesThePayoutReferenceAndThenEmitsPayoutSucceeded() {
        Payment payment = payment(PaymentStatus.FUNDS_RESERVED);
        runsOperation(SUCCEEDED_CONSUMER);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment));
        when(paymentRepository.save(payment)).thenReturn(Mono.just(payment));
        when(paymentEventOutboxService.savePayoutSucceeded(payment)).thenReturn(Mono.empty());

        StepVerifier.create(service.handlePayoutSucceeded(request())).verifyComplete();

        assertThat(payment.getExternalReference()).isEqualTo(payoutId.toString());
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FUNDS_RESERVED);
        assertThat(payment.getReason()).isNull();
        assertThat(payment.getUpdatedAt()).isNotNull();
        InOrder inOrder = inOrder(paymentRepository, paymentEventOutboxService);
        inOrder.verify(paymentRepository).save(payment);
        inOrder.verify(paymentEventOutboxService).savePayoutSucceeded(payment);
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = "FUNDS_RESERVED", mode = EnumSource.Mode.EXCLUDE)
    void emitsNothingForAPaymentThatHasNoReservedFunds(PaymentStatus status) {
        runsOperation(SUCCEEDED_CONSUMER);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment(status)));

        StepVerifier.create(service.handlePayoutSucceeded(request())).verifyComplete();

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(paymentEventOutboxService);
    }

    @Test
    void doesNothingWhenThePayoutWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(payoutId), eq(SUCCEEDED_CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handlePayoutSucceeded(request())).verifyComplete();

        verifyNoInteractions(paymentRepository, paymentEventOutboxService);
    }

    @Test
    void storesThePayoutReferenceAndReasonAndThenEmitsPayoutFailed() {
        Payment payment = payment(PaymentStatus.FUNDS_RESERVED);
        runsOperation(FAILED_CONSUMER);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment));
        when(paymentRepository.save(payment)).thenReturn(Mono.just(payment));
        when(paymentEventOutboxService.savePayoutFailed(payment, REASON)).thenReturn(Mono.empty());

        StepVerifier.create(service.handlePayoutFailed(failedRequest())).verifyComplete();

        assertThat(payment.getExternalReference()).isEqualTo(payoutId.toString());
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FUNDS_RESERVED);
        assertThat(payment.getReason()).isEqualTo(REASON);
        InOrder inOrder = inOrder(paymentRepository, paymentEventOutboxService);
        inOrder.verify(paymentRepository).save(payment);
        inOrder.verify(paymentEventOutboxService).savePayoutFailed(payment, REASON);
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = "FUNDS_RESERVED", mode = EnumSource.Mode.EXCLUDE)
    void emitsNoPayoutFailedForAPaymentThatHasNoReservedFunds(PaymentStatus status) {
        runsOperation(FAILED_CONSUMER);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment(status)));

        StepVerifier.create(service.handlePayoutFailed(failedRequest())).verifyComplete();

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(paymentEventOutboxService);
    }

    private PayoutFailedWebhookRequest failedRequest() {
        return new PayoutFailedWebhookRequest(payoutId, paymentId, REASON);
    }

    private void runsOperation(String consumer) {
        when(inboxMessageProcessor.process(eq(payoutId), eq(consumer), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private PayoutSucceededWebhookRequest request() {
        return new PayoutSucceededWebhookRequest(payoutId, paymentId);
    }

    private Payment payment(PaymentStatus status) {
        return Payment.builder().id(paymentId).status(status).build();
    }
}
