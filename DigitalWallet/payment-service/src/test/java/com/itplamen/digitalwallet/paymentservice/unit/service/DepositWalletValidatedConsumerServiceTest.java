package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.client.BankMockChargeClient;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentStatus;
import com.itplamen.digitalwallet.paymentservice.event.DepositWalletValidatedEvent;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.paymentservice.service.DepositWalletValidatedConsumerService;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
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
class DepositWalletValidatedConsumerServiceTest {

    private static final String CONSUMER = "payment-deposit-wallet-validated";

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private PaymentRepository paymentRepository;
    @Mock
    private BankMockChargeClient bankMockChargeClient;

    @InjectMocks
    private DepositWalletValidatedConsumerService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();

    @Test
    void marksThePendingPaymentWalletValidatedAndThenRequestsTheCharge() {
        Payment payment = payment(PaymentStatus.PENDING);
        runsOperation();
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment));
        when(paymentRepository.save(payment)).thenReturn(Mono.just(payment));
        when(bankMockChargeClient.requestCharge(payment)).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, new DepositWalletValidatedEvent(paymentId))).verifyComplete();

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.WALLET_VALIDATED);
        assertThat(payment.getUpdatedAt()).isNotNull();
        InOrder inOrder = inOrder(paymentRepository, bankMockChargeClient);
        inOrder.verify(paymentRepository).save(payment);
        inOrder.verify(bankMockChargeClient).requestCharge(payment);
    }

    @Test
    void doesNotRequestAChargeForAPaymentThatIsNotPending() {
        runsOperation();
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment(PaymentStatus.WALLET_VALIDATED)));

        StepVerifier.create(service.handle(eventId, new DepositWalletValidatedEvent(paymentId))).verifyComplete();

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(bankMockChargeClient);
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, new DepositWalletValidatedEvent(paymentId))).verifyComplete();

        verifyNoInteractions(paymentRepository, bankMockChargeClient);
    }

    private void runsOperation() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private Payment payment(PaymentStatus status) {
        return Payment.builder().id(paymentId).status(status).build();
    }
}
