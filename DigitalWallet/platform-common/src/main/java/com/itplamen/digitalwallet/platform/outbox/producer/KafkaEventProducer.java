package com.itplamen.digitalwallet.platform.outbox.producer;

import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

@Slf4j
@RequiredArgsConstructor
public class KafkaEventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public Mono<SendResult<String, String>> publish(String topic, String key, String payload, String eventType, String eventId) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, payload);
        record.headers().add(new RecordHeader(EventHeaders.EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8)));

        return Mono.fromFuture(kafkaTemplate.send(record))
                .doOnSuccess(result -> log.debug("Published {} to topic {} with key {}", eventType, topic, key))
                .doOnError(error -> log.error("Failed to publish {} to topic {}", eventType, topic, error));
    }
}
