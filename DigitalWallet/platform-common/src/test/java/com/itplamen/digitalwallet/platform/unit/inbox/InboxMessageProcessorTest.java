package com.itplamen.digitalwallet.platform.unit.inbox;

import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class InboxMessageProcessorTest {

    private static final String CONSUMER = "test-consumer";

    @Mock
    private InboxMessageRepository inboxMessageRepository;
    @Mock
    private TransactionalOperator transactionalOperator;

    private InboxMessageProcessor inboxMessageProcessor;
    private UUID eventId;
    private AtomicInteger executions;

    @BeforeEach
    void setUp() {
        inboxMessageProcessor = new InboxMessageProcessor(inboxMessageRepository, transactionalOperator);
        eventId = UUID.randomUUID();
        executions = new AtomicInteger();
    }

    @Test
    void runsOperationAndReturnsItsResultForNewEvent() {
        runInTransaction();
        when(inboxMessageRepository.insert(eq(eventId), eq(CONSUMER), any(Instant.class))).thenReturn(Mono.just(1));

        StepVerifier.create(inboxMessageProcessor.process(eventId, CONSUMER, () -> {
                    executions.incrementAndGet();
                    return Mono.just("done");
                }))
                .expectNext("done")
                .verifyComplete();

        assertThat(executions).hasValue(1);
        verify(inboxMessageRepository).insert(eq(eventId), eq(CONSUMER), any(Instant.class));
    }

    @Test
    void skipsOperationForDuplicateEvent() {
        runInTransaction();
        when(inboxMessageRepository.insert(eq(eventId), eq(CONSUMER), any(Instant.class))).thenReturn(Mono.just(0));

        StepVerifier.create(inboxMessageProcessor.process(eventId, CONSUMER, () -> {
                    executions.incrementAndGet();
                    return Mono.just("done");
                }))
                .verifyComplete();

        assertThat(executions).hasValue(0);
    }

    @Test
    void propagatesOperationFailure() {
        runInTransaction();
        when(inboxMessageRepository.insert(eq(eventId), eq(CONSUMER), any(Instant.class))).thenReturn(Mono.just(1));

        StepVerifier.create(inboxMessageProcessor.process(eventId, CONSUMER,
                        () -> Mono.<String>error(new IllegalStateException("boom"))))
                .expectErrorMessage("boom")
                .verify();
    }

    @Test
    void runsEverythingInsideTheTransaction() {
        AtomicInteger transactions = new AtomicInteger();
        when(transactionalOperator.transactional(any(Mono.class))).thenAnswer(invocation -> {
            transactions.incrementAndGet();
            return invocation.getArgument(0);
        });
        when(inboxMessageRepository.insert(eq(eventId), eq(CONSUMER), any(Instant.class))).thenReturn(Mono.just(1));

        StepVerifier.create(inboxMessageProcessor.process(eventId, CONSUMER, () -> Mono.just("done")))
                .expectNext("done")
                .verifyComplete();

        assertThat(transactions).hasValue(1);
    }

    @SuppressWarnings("unchecked")
    private void runInTransaction() {
        when(transactionalOperator.transactional(any(Mono.class))).thenAnswer(invocation -> invocation.getArgument(0));
    }
}
