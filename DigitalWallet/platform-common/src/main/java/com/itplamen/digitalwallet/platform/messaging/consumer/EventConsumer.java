package com.itplamen.digitalwallet.platform.messaging.consumer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.GenericTypeResolver;
import reactor.core.publisher.Mono;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

@Slf4j
public abstract class EventConsumer<E> {

    private final Class<E> eventClass = resolveEventClass();

    private ObjectMapper objectMapper;

    @Autowired
    public void setObjectMapper(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    protected abstract String eventType();

    protected abstract Mono<Void> handle(UUID eventId, E event);

    protected boolean hasRequiredId(E event) {
        return true;
    }

    protected Mono<Void> process(ConsumerRecord<String, String> record) {
        return Mono.defer(() -> {
                    String receivedEventType = EventHeaders.eventType(record);
                    if (!eventType().equals(receivedEventType)) {
                        log.debug("Ignoring event type {} from {}", receivedEventType, record.topic());
                        return Mono.<Void>empty();
                    }

                    UUID eventId = EventHeaders.eventId(record);
                    return readEvent(record).flatMap(event -> hasRequiredId(event)
                            ? handle(eventId, event)
                            : Mono.error(new IllegalArgumentException(eventType() + " payload has no ID")));
                })
                .doOnSuccess(ignored -> log.info("Processed {} event from topic {} with key {}", eventType(), record.topic(), record.key()))
                .doOnError(error -> log.error("Failed to process {} event from topic {} with key {}", eventType(), record.topic(), record.key(), error));
    }

    private Mono<E> readEvent(ConsumerRecord<String, String> record) {
        if (record.value() == null || record.value().isBlank()) {
            return Mono.error(new IllegalArgumentException("Empty " + eventType() + " payload"));
        }

        return Mono.fromCallable(() -> objectMapper.readValue(record.value(), eventClass))
                .onErrorMap(JacksonException.class,
                        error -> new IllegalArgumentException("Invalid " + eventType() + " JSON", error));
    }

    @SuppressWarnings("unchecked")
    private Class<E> resolveEventClass() {
        Class<?> resolved = GenericTypeResolver.resolveTypeArgument(getClass(), EventConsumer.class);
        if (resolved == null) {
            throw new IllegalStateException(getClass().getSimpleName() + " must declare its event type as a generic argument of EventConsumer");
        }

        return (Class<E>) resolved;
    }
}
