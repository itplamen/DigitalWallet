package com.itplamen.digitalwallet.paymentservice.consumer;

import com.itplamen.digitalwallet.paymentservice.event.FundsReleasedEvent;
import com.itplamen.digitalwallet.paymentservice.service.FundsReleasedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class FundsReleasedConsumer extends EventConsumer<FundsReleasedEvent> {

    private static final String FUNDS_RELEASED = "FundsReleased";

    private final FundsReleasedConsumerService fundsReleasedConsumerService;

    @KafkaListener(topics = "wallet-events", groupId = "payment-service-funds-released-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return FUNDS_RELEASED;
    }

    @Override
    protected boolean hasRequiredId(FundsReleasedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, FundsReleasedEvent event) {
        return fundsReleasedConsumerService.handle(eventId, event);
    }
}
