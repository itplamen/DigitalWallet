package com.itplamen.digitalwallet.paymentservice.consumer;

import com.itplamen.digitalwallet.paymentservice.event.FundsReservationFailedEvent;
import com.itplamen.digitalwallet.paymentservice.service.FundsReservationFailedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class FundsReservationFailedConsumer extends EventConsumer<FundsReservationFailedEvent> {

    private static final String FUNDS_RESERVATION_FAILED = "FundsReservationFailed";

    private final FundsReservationFailedConsumerService fundsReservationFailedConsumerService;

    @KafkaListener(topics = "wallet-events", groupId = "payment-service-funds-reservation-failed-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return FUNDS_RESERVATION_FAILED;
    }

    @Override
    protected boolean hasRequiredId(FundsReservationFailedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, FundsReservationFailedEvent event) {
        return fundsReservationFailedConsumerService.handle(eventId, event);
    }
}
