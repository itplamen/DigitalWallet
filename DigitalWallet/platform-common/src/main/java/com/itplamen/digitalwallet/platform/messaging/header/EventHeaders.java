package com.itplamen.digitalwallet.platform.messaging.header;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

public final class EventHeaders {

    public static final String EVENT_TYPE = "eventType";
    public static final String EVENT_ID = "eventId";

    private EventHeaders() {
    }

    public static String eventType(ConsumerRecord<String, String> record) {
        return value(record, EVENT_TYPE);
    }

    public static UUID eventId(ConsumerRecord<String, String> record) {
        return UUID.fromString(value(record, EVENT_ID));
    }

    private static String value(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null) {
            throw new IllegalArgumentException("Missing " + name + " header");
        }

        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
