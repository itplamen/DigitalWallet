package com.itplamen.digitalwallet.paymentservice.consumer;

import com.itplamen.digitalwallet.paymentservice.event.FundsCapturedEvent;
import com.itplamen.digitalwallet.paymentservice.service.FundsCapturedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class FundsCapturedConsumer extends EventConsumer<FundsCapturedEvent> {

    private static final String FUNDS_CAPTURED = "FundsCaptured";

    private final FundsCapturedConsumerService fundsCapturedConsumerService;

    @KafkaListener(topics = "wallet-events", groupId = "payment-service-funds-captured-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return FUNDS_CAPTURED;
    }

    @Override
    protected boolean hasRequiredId(FundsCapturedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, FundsCapturedEvent event) {
        return fundsCapturedConsumerService.handle(eventId, event);
    }
}
