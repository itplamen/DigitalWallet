package com.itplamen.digitalwallet.account.unit.service;

import com.itplamen.digitalwallet.account.event.AccountsRejectedEvent;
import com.itplamen.digitalwallet.account.event.TransferRequestedEvent;
import com.itplamen.digitalwallet.account.service.OutboxMessageService;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxMessageServiceTest {

    @Mock
    private OutboxMessageWriter outboxMessageWriter;

    private OutboxMessageService outboxMessageService;

    @BeforeEach
    void setUp() {
        outboxMessageService = new OutboxMessageService(outboxMessageWriter);
    }

    @Test
    void savesAccountsValidatedForTheTransferAggregate() {
        TransferRequestedEvent event = new TransferRequestedEvent(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("25.50"), "EUR");
        when(outboxMessageWriter.save("Transfer", event.id(), "AccountsValidated", event)).thenReturn(Mono.empty());

        StepVerifier.create(outboxMessageService.saveAccountsValidated(event)).verifyComplete();

        verify(outboxMessageWriter).save("Transfer", event.id(), "AccountsValidated", event);
    }

    @Test
    void savesAccountsRejectedForTheTransferAggregate() {
        AccountsRejectedEvent event = new AccountsRejectedEvent(UUID.randomUUID(), "SOURCE_ACCOUNT_NOT_FOUND");
        when(outboxMessageWriter.save("Transfer", event.transferId(), "AccountsRejected", event)).thenReturn(Mono.empty());

        StepVerifier.create(outboxMessageService.saveAccountsRejected(event)).verifyComplete();

        verify(outboxMessageWriter).save("Transfer", event.transferId(), "AccountsRejected", event);
    }
}
