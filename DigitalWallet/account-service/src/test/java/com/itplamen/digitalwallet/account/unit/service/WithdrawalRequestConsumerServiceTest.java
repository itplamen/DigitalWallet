package com.itplamen.digitalwallet.account.unit.service;

import com.itplamen.digitalwallet.account.event.PaymentAccountRejectedEvent;
import com.itplamen.digitalwallet.account.event.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.account.service.AccountEligibilityValidator;
import com.itplamen.digitalwallet.account.service.AccountEligibilityValidator.ValidationResult;
import com.itplamen.digitalwallet.account.service.OutboxMessageService;
import com.itplamen.digitalwallet.account.service.WithdrawalRequestConsumerService;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.function.Supplier;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WithdrawalRequestConsumerServiceTest {

    private static final String CONSUMER = "account-withdrawal-validator";

    @Mock
    private AccountEligibilityValidator accountEligibilityValidator;
    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private OutboxMessageService outboxMessageService;

    @InjectMocks
    private WithdrawalRequestConsumerService service;

    private final UUID eventId = UUID.randomUUID();
    private final WithdrawalRequestedEvent event =
            new WithdrawalRequestedEvent(UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("25.50"), "EUR");

    @Test
    void storesWithdrawalAccountValidatedWhenTheAccountIsEligible() {
        givenValidation(new ValidationResult(true, null));
        when(outboxMessageService.saveWithdrawalAccountValidated(event)).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, event)).verifyComplete();

        verify(outboxMessageService).saveWithdrawalAccountValidated(event);
        verify(outboxMessageService, never()).savePaymentAccountRejected(any());
    }

    @Test
    void storesPaymentAccountRejectedWhenTheAccountIsNotEligible() {
        PaymentAccountRejectedEvent rejected = new PaymentAccountRejectedEvent(event.id(), "PAYMENT_LIMIT_EXCEEDED");
        givenValidation(new ValidationResult(false, rejected.reason()));
        when(outboxMessageService.savePaymentAccountRejected(rejected)).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, event)).verifyComplete();

        verify(outboxMessageService).savePaymentAccountRejected(rejected);
        verify(outboxMessageService, never()).saveWithdrawalAccountValidated(any());
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, event)).verifyComplete();

        verifyNoInteractions(accountEligibilityValidator, outboxMessageService);
    }

    private void givenValidation(ValidationResult result) {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
        when(accountEligibilityValidator.validatePaymentAccount(event.accountId(), event.amount()))
                .thenReturn(Mono.just(result));
    }
}
