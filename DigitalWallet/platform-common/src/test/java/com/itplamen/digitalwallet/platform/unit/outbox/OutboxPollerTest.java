package com.itplamen.digitalwallet.platform.unit.outbox;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.producer.KafkaEventProducer;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.platform.outbox.worker.OutboxPoller;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.scheduling.annotation.EnableScheduling;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OutboxPollerTest {

    private static final Duration LONGER_THAN_THE_POLL_DELAY = Duration.ofSeconds(3);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final OutboxMessageRepository repository = mock(OutboxMessageRepository.class);
    private final AtomicInteger runs = new AtomicInteger();
    private final Sinks.Empty<OutboxMessage> firstBatch = Sinks.empty();

    @Test
    void startsTheNextRunOnlyAfterThePreviousBatchHasFinished() {
        when(repository.findUnpublished(anyInt())).thenReturn(Flux.defer(() ->
                runs.incrementAndGet() == 1 ? firstBatch.asMono().flux() : Flux.empty()));

        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.registerBean(OutboxPoller.class,
                    () -> new OutboxPoller(repository, mock(KafkaEventProducer.class), "topic"));
            context.register(Scheduling.class);
            context.refresh();

            await().during(LONGER_THAN_THE_POLL_DELAY).atMost(TIMEOUT).until(() -> runs.get() == 1);
            firstBatch.tryEmitEmpty();

            await().atMost(TIMEOUT).until(() -> runs.get() > 1);
        }
    }

    @EnableScheduling
    static class Scheduling {
    }
}
