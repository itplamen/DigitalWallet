package com.itplamen.digitalwallet.platform.unit.messaging;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventHeadersTest {

    @Test
    void readsEventTypeHeader() {
        ConsumerRecord<String, String> record = record();
        record.headers().add(EventHeaders.EVENT_TYPE, "FundsReserved".getBytes(StandardCharsets.UTF_8));

        assertThat(EventHeaders.eventType(record)).isEqualTo("FundsReserved");
    }

    @Test
    void readsEventIdHeaderAsUuid() {
        UUID eventId = UUID.randomUUID();
        ConsumerRecord<String, String> record = record();
        record.headers().add(EventHeaders.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));

        assertThat(EventHeaders.eventId(record)).isEqualTo(eventId);
    }

    @Test
    void usesLastValueWhenHeaderIsRepeated() {
        ConsumerRecord<String, String> record = record();
        record.headers().add(EventHeaders.EVENT_TYPE, "First".getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_TYPE, "Second".getBytes(StandardCharsets.UTF_8));

        assertThat(EventHeaders.eventType(record)).isEqualTo("Second");
    }

    @Test
    void failsWhenEventTypeHeaderIsMissing() {
        assertThatThrownBy(() -> EventHeaders.eventType(record()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Missing eventType header");
    }

    @Test
    void failsWhenEventIdHeaderIsMissing() {
        assertThatThrownBy(() -> EventHeaders.eventId(record()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Missing eventId header");
    }

    @Test
    void failsWhenEventIdIsNotAUuid() {
        ConsumerRecord<String, String> record = record();
        record.headers().add(EventHeaders.EVENT_ID, "not-a-uuid".getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> EventHeaders.eventId(record)).isInstanceOf(IllegalArgumentException.class);
    }

    private ConsumerRecord<String, String> record() {
        return new ConsumerRecord<>("topic", 0, 0L, "key", "{}");
    }
}
