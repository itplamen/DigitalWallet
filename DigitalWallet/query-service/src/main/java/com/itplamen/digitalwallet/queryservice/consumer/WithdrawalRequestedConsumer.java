package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.payment.PaymentEventType;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.queryservice.service.WithdrawalConsumerService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class WithdrawalRequestedConsumer extends EventConsumer<WithdrawalRequestedEvent> {

    private final WithdrawalConsumerService consumerService;

    @KafkaListener(topics = "payment-events", groupId = "query-service-withdrawal-requested-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return PaymentEventType.WITHDRAWAL_REQUESTED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(WithdrawalRequestedEvent event) {
        return event.id() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, WithdrawalRequestedEvent event) {
        return consumerService.handleRequested(eventId, event);
    }
}
