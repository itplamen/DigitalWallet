package com.itplamen.digitalwallet.platform.unit.messaging;

import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventConsumerTest {

    private static final String EVENT_TYPE = "SampleHappened";

    private final List<Handled> handled = new ArrayList<>();
    private UUID eventId;
    private SampleConsumer consumer;

    @BeforeEach
    void setUp() {
        eventId = UUID.randomUUID();
        consumer = new SampleConsumer(handled);
        consumer.setObjectMapper(JsonMapper.builder().build());
    }

    @Test
    void passesEventIdAndDeserializedEventToHandler() {
        UUID sampleId = UUID.randomUUID();

        StepVerifier.create(consumer.consume(record(EVENT_TYPE, "{\"id\":\"" + sampleId + "\",\"name\":\"abc\"}"))).verifyComplete();

        assertThat(handled).containsExactly(new Handled(eventId, new SampleEvent(sampleId, "abc")));
    }

    @Test
    void ignoresOtherEventTypesWithoutCallingHandler() {
        StepVerifier.create(consumer.consume(record("SomethingElse", "{}"))).verifyComplete();

        assertThat(handled).isEmpty();
    }

    @Test
    void ignoresUnknownPayloadFields() {
        StepVerifier.create(consumer.consume(record(EVENT_TYPE, "{\"id\":\"" + UUID.randomUUID() + "\",\"extra\":1}"))).verifyComplete();

        assertThat(handled).hasSize(1);
    }

    @Test
    void failsOnBlankPayload() {
        StepVerifier.create(consumer.consume(record(EVENT_TYPE, " ")))
                .expectErrorMessage("Empty SampleHappened payload")
                .verify();

        assertThat(handled).isEmpty();
    }

    @Test
    void failsOnNullPayload() {
        StepVerifier.create(consumer.consume(record(EVENT_TYPE, null)))
                .expectErrorMessage("Empty SampleHappened payload")
                .verify();
    }

    @Test
    void failsOnInvalidJson() {
        StepVerifier.create(consumer.consume(record(EVENT_TYPE, "{not json")))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(IllegalArgumentException.class);
                    assertThat(error).hasMessage("Invalid SampleHappened JSON");
                })
                .verify();

        assertThat(handled).isEmpty();
    }

    @Test
    void failsWhenEventTypeHeaderIsMissing() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0L, "key", "{}");

        StepVerifier.create(consumer.consume(record))
                .expectErrorMessage("Missing eventType header")
                .verify();
    }

    @Test
    void failsWhenEventIdHeaderIsMissing() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0L, "key", "{}");
        record.headers().add(EventHeaders.EVENT_TYPE, EVENT_TYPE.getBytes(StandardCharsets.UTF_8));

        StepVerifier.create(consumer.consume(record))
                .expectErrorMessage("Missing eventId header")
                .verify();
    }

    @Test
    void propagatesHandlerFailure() {
        SampleConsumer failing = new SampleConsumer(handled) {
            @Override
            protected Mono<Void> handle(UUID eventId, SampleEvent event) {
                return Mono.error(new IllegalStateException("boom"));
            }
        };
        failing.setObjectMapper(JsonMapper.builder().build());

        StepVerifier.create(failing.consume(record(EVENT_TYPE, "{\"id\":\"" + UUID.randomUUID() + "\"}")))
                .expectErrorMessage("boom")
                .verify();
    }

    @Test
    void failsWithoutCallingHandlerWhenRequiredIdIsMissing() {
        SampleConsumer requiringId = new SampleConsumer(handled) {
            @Override
            protected boolean hasRequiredId(SampleEvent event) {
                return event.id() != null;
            }
        };
        requiringId.setObjectMapper(JsonMapper.builder().build());

        StepVerifier.create(requiringId.consume(record(EVENT_TYPE, "{\"name\":\"abc\"}")))
                .expectErrorMessage("SampleHappened payload has no ID")
                .verify();

        assertThat(handled).isEmpty();
    }

    @Test
    void callsHandlerWhenRequiredIdIsPresent() {
        SampleConsumer requiringId = new SampleConsumer(handled) {
            @Override
            protected boolean hasRequiredId(SampleEvent event) {
                return event.id() != null;
            }
        };
        requiringId.setObjectMapper(JsonMapper.builder().build());

        StepVerifier.create(requiringId.consume(record(EVENT_TYPE, "{\"id\":\"" + UUID.randomUUID() + "\"}"))).verifyComplete();

        assertThat(handled).hasSize(1);
    }

    @Test
    void failsWhenEventClassIsNotDeclaredAsGenericArgument() {
        assertThatThrownBy(RawConsumer::new)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must declare its event type");
    }

    private ConsumerRecord<String, String> record(String eventType, String payload) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0L, "key", payload);
        record.headers().add(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        return record;
    }

    record SampleEvent(UUID id, String name) { }

    record Handled(UUID eventId, SampleEvent event) { }

    static class SampleConsumer extends EventConsumer<SampleEvent> {

        private final List<Handled> handled;

        SampleConsumer(List<Handled> handled) {
            this.handled = handled;
        }

        Mono<Void> consume(ConsumerRecord<String, String> record) {
            return process(record);
        }

        @Override
        protected String eventType() {
            return EVENT_TYPE;
        }

        @Override
        protected Mono<Void> handle(UUID eventId, SampleEvent event) {
            handled.add(new Handled(eventId, event));
            return Mono.empty();
        }
    }

    @SuppressWarnings("rawtypes")
    static class RawConsumer extends EventConsumer {

        @Override
        protected String eventType() {
            return EVENT_TYPE;
        }

        @Override
        protected Mono<Void> handle(UUID eventId, Object event) {
            return Mono.empty();
        }
    }
}
