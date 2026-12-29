package com.itplamen.digitalwallet.paymentservice.unit.service;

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

    private static final String CONSUMER = "payment-payout-succeeded-webhook";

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
        runsOperation();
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
        runsOperation();
        when(paymentRepository.findById(paymentId)).thenReturn(Mono.just(payment(status)));

        StepVerifier.create(service.handlePayoutSucceeded(request())).verifyComplete();

        verify(paymentRepository, never()).save(any());
        verifyNoInteractions(paymentEventOutboxService);
    }

    @Test
    void doesNothingWhenThePayoutWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(payoutId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handlePayoutSucceeded(request())).verifyComplete();

        verifyNoInteractions(paymentRepository, paymentEventOutboxService);
    }

    private void runsOperation() {
        when(inboxMessageProcessor.process(eq(payoutId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
    }

    private PayoutSucceededWebhookRequest request() {
        return new PayoutSucceededWebhookRequest(payoutId, paymentId);
    }

    private Payment payment(PaymentStatus status) {
        return Payment.builder().id(paymentId).status(status).build();
    }
}
