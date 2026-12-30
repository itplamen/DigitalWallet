package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
import com.itplamen.digitalwallet.paymentservice.service.PendingPaymentFailureService;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PendingPaymentFailureServiceTest {

    private static final String REASON = "INSUFFICIENT_FUNDS";

    @Mock
    private PaymentRepository paymentRepository;
    @Mock
    private PaymentEventOutboxService paymentEventOutboxService;

    @InjectMocks
    private PendingPaymentFailureService service;

    private final UUID paymentId = UUID.randomUUID();

    @Test
    void failsAPendingWithdrawalAndThenEmitsWithdrawalFailed() {
        Payment payment = withdrawal(PaymentStatus.PENDING);
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment));
        when(paymentRepository.save(payment)).thenReturn(Mono.just(payment));
        when(paymentEventOutboxService.saveWithdrawalFailed(payment)).thenReturn(Mono.empty());

        StepVerifier.create(service.fail(paymentId, REASON)).verifyComplete();

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(payment.getReason()).isEqualTo(REASON);
        assertThat(payment.getUpdatedAt()).isNotNull();
        InOrder inOrder = inOrder(paymentRepository, paymentEventOutboxService);
        inOrder.verify(paymentRepository).save(payment);
        inOrder.verify(paymentEventOutboxService).saveWithdrawalFailed(payment);
    }

    @Test
    void failsAPendingDepositAndThenEmitsDepositFailed() {
        Payment payment = Payment.builder().id(paymentId).type(PaymentType.DEPOSIT).status(PaymentStatus.PENDING).build();
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment));
        when(paymentRepository.save(payment)).thenReturn(Mono.just(payment));
        when(paymentEventOutboxService.saveDepositFailed(payment)).thenReturn(Mono.empty());

        StepVerifier.create(service.fail(paymentId, "CURRENCY_MISMATCH")).verifyComplete();

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(payment.getReason()).isEqualTo("CURRENCY_MISMATCH");
        verify(paymentEventOutboxService).saveDepositFailed(payment);
        verify(paymentEventOutboxService, never()).saveWithdrawalFailed(any());
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = "PENDING", mode = EnumSource.Mode.EXCLUDE)
    void doesNotFailAPaymentThatIsNotPending(PaymentStatus status) {
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(withdrawal(status)));

        StepVerifier.create(service.fail(paymentId, REASON)).verifyComplete();

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(paymentEventOutboxService);
    }

    private Payment withdrawal(PaymentStatus status) {
        return Payment.builder().id(paymentId).type(PaymentType.WITHDRAWAL).status(status).build();
    }
}
