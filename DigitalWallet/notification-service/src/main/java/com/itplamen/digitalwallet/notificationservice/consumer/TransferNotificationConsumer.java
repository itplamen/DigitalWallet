package com.itplamen.digitalwallet.notificationservice.consumer;

import com.itplamen.digitalwallet.contracts.transfer.TransferCompletedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.contracts.transfer.TransferFailedEvent;
import com.itplamen.digitalwallet.notificationservice.service.NotificationDeliveryService;
import com.itplamen.digitalwallet.platform.messaging.header.EventHeaders;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class TransferNotificationConsumer {

    private static final String COMPLETED = "COMPLETED";
    private static final String FAILED = "FAILED";

    private final ObjectMapper objectMapper;
    private final NotificationDeliveryService notificationDeliveryService;

    @KafkaListener(topics = "transfer-events", groupId = "notification-service-group")
    public Mono<Void> consumeTransferEvent(ConsumerRecord<String, String> record) {
        return Mono.defer(() -> {
            String eventType = EventHeaders.eventType(record);
            if (TransferEventType.TRANSFER_COMPLETED.getEventType().equals(eventType)) {
                return read(record, TransferCompletedEvent.class).flatMap(event -> notificationDeliveryService.processTransfer(
                        EventHeaders.eventId(record),
                        event.transferId(),
                        event.sourceAccountId(),
                        event.targetAccountId(),
                        COMPLETED,
                        null,
                        event.amount(),
                        event.currency()));
            }

            if (TransferEventType.TRANSFER_FAILED.getEventType().equals(eventType)) {
                return read(record, TransferFailedEvent.class).flatMap(event -> failedNotification(EventHeaders.eventId(record), event));
            }

            return Mono.empty();
        }).doOnError(error -> log.error(
                "Failed to process transfer notification event from topic [{}], partition [{}]",
                record.topic(), record.partition(), error));
    }

    private Mono<Void> failedNotification(UUID eventId, TransferFailedEvent event) {
        if (event.reason() == null || event.reason().isBlank()) {
            return Mono.error(new IllegalArgumentException("TransferFailed payload must include a reason"));
        }

        return notificationDeliveryService.processTransfer(
                eventId,
                event.transferId(),
                event.sourceAccountId(),
                event.targetAccountId(),
                FAILED,
                event.reason(),
                event.amount(),
                event.currency());
    }

    private <E> Mono<E> read(ConsumerRecord<String, String> record, Class<E> eventClass) {
        if (record.value() == null || record.value().isBlank()) {
            return Mono.error(new IllegalArgumentException("Empty transfer event payload"));
        }

        return Mono.fromCallable(() -> objectMapper.readValue(record.value(), eventClass))
                .onErrorMap(JacksonException.class, error -> new IllegalArgumentException("Invalid transfer event JSON", error));
    }
}
