package com.itplamen.digitalwallet.paymentservice.unit.service;

import com.itplamen.digitalwallet.paymentservice.event.DepositWalletRejectedEvent;
import com.itplamen.digitalwallet.paymentservice.service.DepositWalletRejectedConsumerService;
import com.itplamen.digitalwallet.paymentservice.service.PendingPaymentFailureService;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.UUID;
import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DepositWalletRejectedConsumerServiceTest {

    private static final String CONSUMER = "payment-deposit-wallet-rejected";
    private static final String REASON = "PAYMENT_LIMIT_EXCEEDED";

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private PendingPaymentFailureService pendingPaymentFailureService;

    @InjectMocks
    private DepositWalletRejectedConsumerService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();

    @Test
    void failsThePendingPaymentWithTheReasonOfTheAccount() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
        when(pendingPaymentFailureService.fail(paymentId, REASON)).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, new DepositWalletRejectedEvent(paymentId, REASON)))
                .verifyComplete();

        verify(pendingPaymentFailureService).fail(paymentId, REASON);
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, new DepositWalletRejectedEvent(paymentId, REASON)))
                .verifyComplete();

        verifyNoInteractions(pendingPaymentFailureService);
    }
}
