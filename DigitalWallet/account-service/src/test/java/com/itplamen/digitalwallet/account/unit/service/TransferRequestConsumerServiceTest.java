package com.itplamen.digitalwallet.account.unit.service;

import com.itplamen.digitalwallet.account.event.AccountsRejectedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferRequestedEvent;
import com.itplamen.digitalwallet.account.service.AccountEligibilityValidator;
import com.itplamen.digitalwallet.account.service.AccountEligibilityValidator.ValidationResult;
import com.itplamen.digitalwallet.account.service.OutboxMessageService;
import com.itplamen.digitalwallet.account.service.TransferRequestConsumerService;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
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
class TransferRequestConsumerServiceTest {

    private static final String CONSUMER = "account-transfer-validator";

    @Mock
    private AccountEligibilityValidator accountEligibilityValidator;
    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private OutboxMessageService outboxMessageService;

    private TransferRequestConsumerService service;
    private UUID eventId;
    private TransferRequestedEvent event;

    @BeforeEach
    void setUp() {
        service = new TransferRequestConsumerService(accountEligibilityValidator, inboxMessageProcessor, outboxMessageService);
        eventId = UUID.randomUUID();
        event = new TransferRequestedEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("25.50"), "EUR");
    }

    @Test
    void storesAccountsValidatedWhenBothAccountsAreEligible() {
        runsOperation();
        when(accountEligibilityValidator.validateTransferAccounts(event.sourceAccountId(), event.targetAccountId(), event.amount()))
                .thenReturn(Mono.just(new ValidationResult(true, null)));
        when(outboxMessageService.saveAccountsValidated(event)).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, event)).verifyComplete();

        verify(inboxMessageProcessor).process(eq(eventId), eq(CONSUMER), any());
        verify(outboxMessageService).saveAccountsValidated(event);
        verify(outboxMessageService, never()).saveAccountsRejected(any());
    }

    @Test
    void storesAccountsRejectedWithReasonWhenValidationFails() {
        runsOperation();
        when(accountEligibilityValidator.validateTransferAccounts(event.sourceAccountId(), event.targetAccountId(), event.amount()))
                .thenReturn(Mono.just(new ValidationResult(false, "SOURCE_KYC_NOT_CHECKED")));
        when(outboxMessageService.saveAccountsRejected(new AccountsRejectedEvent(event.id(), "SOURCE_KYC_NOT_CHECKED")))
                .thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, event)).verifyComplete();

        verify(outboxMessageService).saveAccountsRejected(new AccountsRejectedEvent(event.id(), "SOURCE_KYC_NOT_CHECKED"));
        verify(outboxMessageService, never()).saveAccountsValidated(any());
    }

    @Test
    void doesNothingWhenEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(service.handle(eventId, event)).verifyComplete();

        verifyNoInteractions(accountEligibilityValidator, outboxMessageService);
    }

    @Test
    void propagatesValidationFailure() {
        runsOperation();
        when(accountEligibilityValidator.validateTransferAccounts(event.sourceAccountId(), event.targetAccountId(), event.amount()))
                .thenReturn(Mono.error(new IllegalStateException("db down")));

        StepVerifier.create(service.handle(eventId, event)).expectErrorMessage("db down").verify();

        verifyNoInteractions(outboxMessageService);
    }

    @SuppressWarnings("unchecked")
    private void runsOperation() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenAnswer(invocation -> {
            Supplier<Mono<Void>> operation = invocation.getArgument(2);
            return operation.get();
        });
    }
}
