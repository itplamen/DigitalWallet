package com.itplamen.digitalwallet.paymentservice.consumer;

import com.itplamen.digitalwallet.paymentservice.event.FundsReservedEvent;
import com.itplamen.digitalwallet.paymentservice.service.FundsReservedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class FundsReservedConsumer extends EventConsumer<FundsReservedEvent> {

    private static final String FUNDS_RESERVED = "FundsReserved";

    private final FundsReservedConsumerService fundsReservedConsumerService;

    @KafkaListener(topics = "wallet-events", groupId = "payment-service-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return FUNDS_RESERVED;
    }

    @Override
    protected boolean hasRequiredId(FundsReservedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, FundsReservedEvent event) {
        return fundsReservedConsumerService.handle(eventId, event);
    }
}
