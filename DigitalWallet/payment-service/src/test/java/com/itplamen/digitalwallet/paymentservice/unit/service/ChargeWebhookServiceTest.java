package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.dto.ChargeFailedWebhookRequest;
import com.itplamen.digitalwallet.paymentservice.dto.ChargeSucceededWebhookRequest;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.paymentservice.service.ChargeWebhookService;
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
class ChargeWebhookServiceTest {

    private static final String SUCCEEDED_CONSUMER = "payment-charge-succeeded-webhook";

    private static final String FAILED_CONSUMER = "payment-charge-failed-webhook";
    private static final String REASON = "AMOUNT_LIMIT_EXCEEDED";

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private PaymentRepository paymentRepository;
    @Mock
    private PaymentEventOutboxService paymentEventOutboxService;

    @InjectMocks
    private ChargeWebhookService service;

    private final UUID chargeId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();

    @Test
    void marksThePaymentChargedAndThenEmitsDepositConfirmed() {
        Payment payment = payment(PaymentStatus.WALLET_VALIDATED);
        runsOperation(SUCCEEDED_CONSUMER);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment));
        when(paymentRepository.save(payment)).thenReturn(Mono.just(payment));
        when(paymentEventOutboxService.saveDepositConfirmed(payment)).thenReturn(Mono.empty());

        StepVerifier.create(service.handleChargeSucceeded(request())).verifyComplete();

        assertThat(payment.getExternalReference()).isEqualTo(chargeId.toString());
        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.CHARGED);
        assertThat(payment.getReason()).isNull();
        assertThat(payment.getUpdatedAt()).isNotNull();
        InOrder inOrder = inOrder(paymentRepository, paymentEventOutboxService);
        inOrder.verify(paymentRepository).save(payment);
        inOrder.verify(paymentEventOutboxService).saveDepositConfirmed(payment);
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = "WALLET_VALIDATED", mode = EnumSource.Mode.EXCLUDE)
    void emitsNothingForAPaymentThatIsNotWalletValidated(PaymentStatus status) {
        runsOperation(SUCCEEDED_CONSUMER);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment(status)));

        StepVerifier.create(service.handleChargeSucceeded(request())).verifyComplete();

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(paymentEventOutboxService);
    }

    @Test
    void doesNothingWhenTheChargeWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(chargeId), eq(SUCCEEDED_CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handleChargeSucceeded(request())).verifyComplete();

        verifyNoInteractions(paymentRepository, paymentEventOutboxService);
    }

    @Test
    void marksThePaymentFailedWithTheReasonAndThenEmitsDepositFailed() {
        Payment payment = payment(PaymentStatus.WALLET_VALIDATED);
        runsOperation(FAILED_CONSUMER);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment));
        when(paymentRepository.save(payment)).thenReturn(Mono.just(payment));
        when(paymentEventOutboxService.saveDepositFailed(payment)).thenReturn(Mono.empty());

        StepVerifier.create(service.handleChargeFailed(failedRequest())).verifyComplete();

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(payment.getReason()).isEqualTo(REASON);
        assertThat(payment.getExternalReference()).isEqualTo(chargeId.toString());
        assertThat(payment.getUpdatedAt()).isNotNull();
        InOrder inOrder = inOrder(paymentRepository, paymentEventOutboxService);
        inOrder.verify(paymentRepository).save(payment);
        inOrder.verify(paymentEventOutboxService).saveDepositFailed(payment);
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = "WALLET_VALIDATED", mode = EnumSource.Mode.EXCLUDE)
    void emitsNoDepositFailedForAPaymentThatIsNotWalletValidated(PaymentStatus status) {
        runsOperation(FAILED_CONSUMER);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment(status)));

        StepVerifier.create(service.handleChargeFailed(failedRequest())).verifyComplete();

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(paymentEventOutboxService);
    }

    private ChargeFailedWebhookRequest failedRequest() {
        return new ChargeFailedWebhookRequest(chargeId, paymentId, REASON);
    }

    private void runsOperation(String consumer) {
        when(inboxMessageProcessor.process(eq(chargeId), eq(consumer), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private ChargeSucceededWebhookRequest request() {
        return new ChargeSucceededWebhookRequest(chargeId, paymentId);
    }

    private Payment payment(PaymentStatus status) {
        return Payment.builder().id(paymentId).status(status).build();
    }
}
