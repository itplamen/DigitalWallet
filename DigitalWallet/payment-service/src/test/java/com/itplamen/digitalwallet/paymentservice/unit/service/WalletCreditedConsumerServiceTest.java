package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.event.WalletCreditedEvent;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.paymentservice.service.WalletCreditedConsumerService;
import com.itplamen.digitalwallet.paymentservice.service.PaymentEventOutboxService;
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
class WalletCreditedConsumerServiceTest {

    private static final String CONSUMER = "payment-wallet-credited";

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private PaymentRepository paymentRepository;
    @Mock
    private PaymentEventOutboxService paymentEventOutboxService;

    @InjectMocks
    private WalletCreditedConsumerService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();

    @Test
    void completesThePaymentAndThenEmitsDepositCompleted() {
        Payment payment = payment(PaymentStatus.CHARGED);
        runsOperation();
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment));
        when(paymentRepository.save(payment)).thenReturn(Mono.just(payment));
        when(paymentEventOutboxService.saveDepositCompleted(payment)).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, new WalletCreditedEvent(paymentId))).verifyComplete();

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(payment.getUpdatedAt()).isNotNull();
        InOrder inOrder = inOrder(paymentRepository, paymentEventOutboxService);
        inOrder.verify(paymentRepository).save(payment);
        inOrder.verify(paymentEventOutboxService).saveDepositCompleted(payment);
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = "CHARGED", mode = EnumSource.Mode.EXCLUDE)
    void doesNotCompleteAPaymentThatWasNotCharged(PaymentStatus status) {
        runsOperation();
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment(status)));

        StepVerifier.create(service.handle(eventId, new WalletCreditedEvent(paymentId))).verifyComplete();

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(paymentEventOutboxService);
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, new WalletCreditedEvent(paymentId))).verifyComplete();

        verifyNoInteractions(paymentRepository, paymentEventOutboxService);
    }

    private void runsOperation() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private Payment payment(PaymentStatus status) {
        return Payment.builder().id(paymentId).status(status).build();
    }
}
