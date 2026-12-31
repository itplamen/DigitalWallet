package com.itplamen.digitalwallet.platform.unit.messaging;

import com.itplamen.digitalwallet.platform.messaging.exception.NonRetryableEventException;
import com.itplamen.digitalwallet.platform.messaging.recovery.FailedEventRecovery;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class FailedEventRecoveryTest {

    private static final int MAX_RETRIES = 2;

    private final ConsumerRecordRecoverer deadLetterPublisher = mock(ConsumerRecordRecoverer.class);
    private final FailedEventRecovery recovery = new FailedEventRecovery(deadLetterPublisher, Duration.ofMillis(1), MAX_RETRIES);
    private final ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "key", "value");
    private final AtomicInteger attempts = new AtomicInteger();

    @Test
    void completesWithoutDeadLetteringWhenARetrySucceeds() {
        Mono<String> processing = Mono.defer(() -> attempts.incrementAndGet() == 1
                ? Mono.error(new IllegalStateException("conflict"))
                : Mono.just("done"));

        StepVerifier.create(recovery.recover(record, processing)).expectNext("done").verifyComplete();

        verifyNoInteractions(deadLetterPublisher);
    }

    @Test
    void deadLettersAfterTheLastRetry() {
        IllegalStateException failure = new IllegalStateException("still failing");

        StepVerifier.create(recovery.recover(record, failing(failure))).verifyComplete();

        assertThat(attempts).hasValue(MAX_RETRIES + 1);
        verify(deadLetterPublisher).accept(record, failure);
    }

    @ParameterizedTest
    @MethodSource("nonRetryableFailures")
    void deadLettersANonRetryableFailureAtOnce(RuntimeException failure) {
        StepVerifier.create(recovery.recover(record, failing(failure))).verifyComplete();

        assertThat(attempts).hasValue(1);
        verify(deadLetterPublisher).accept(record, failure);
    }

    @Test
    void keepsTryingToDeadLetterUntilItSucceeds() {
        IllegalArgumentException failure = new IllegalArgumentException("invalid");
        doThrow(new IllegalStateException("broker down")).doNothing().when(deadLetterPublisher).accept(record, failure);

        StepVerifier.create(recovery.recover(record, failing(failure))).verifyComplete();

        verify(deadLetterPublisher, times(2)).accept(record, failure);
    }

    private static Stream<RuntimeException> nonRetryableFailures() {
        return Stream.of(new IllegalArgumentException("invalid"), new NonRetryableEventException("wrong status"));
    }

    private Mono<String> failing(RuntimeException failure) {
        return Mono.defer(() -> {
            attempts.incrementAndGet();
            return Mono.error(failure);
        });
    }
}
