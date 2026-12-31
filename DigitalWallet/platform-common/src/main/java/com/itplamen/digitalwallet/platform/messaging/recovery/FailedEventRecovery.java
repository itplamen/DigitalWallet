package com.itplamen.digitalwallet.platform.messaging.recovery;

import com.itplamen.digitalwallet.platform.messaging.exception.NonRetryableEventException;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;

@RequiredArgsConstructor
public class FailedEventRecovery {

    private static final Duration MAX_DEAD_LETTER_BACKOFF = Duration.ofSeconds(30);

    private final ConsumerRecordRecoverer deadLetterPublisher;
    private final Duration initialInterval;
    private final int maxRetries;

    public <T> Mono<T> recover(ConsumerRecord<?, ?> record, Mono<T> processing) {
        return processing
                .retryWhen(Retry.backoff(maxRetries, initialInterval)
                        .filter(this::isRetryable)
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
                .onErrorResume(Exception.class, error -> deadLetter(record, error));
    }

    private boolean isRetryable(Throwable error) {
        return !(error instanceof IllegalArgumentException || error instanceof NonRetryableEventException);
    }

    // Completing with an error would make Spring Kafka retry, which stalls the partition of an async listener.
    private <T> Mono<T> deadLetter(ConsumerRecord<?, ?> record, Exception error) {
        return Mono.<T>fromRunnable(() -> deadLetterPublisher.accept(record, error))
                .subscribeOn(Schedulers.boundedElastic())
                .retryWhen(Retry.backoff(Long.MAX_VALUE, initialInterval).maxBackoff(MAX_DEAD_LETTER_BACKOFF));
    }
}
