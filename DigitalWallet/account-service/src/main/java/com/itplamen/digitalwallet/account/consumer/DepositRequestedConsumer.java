package com.itplamen.digitalwallet.account.consumer;

import com.itplamen.digitalwallet.contracts.payment.DepositRequestedEvent;
import com.itplamen.digitalwallet.contracts.payment.PaymentEventType;
import com.itplamen.digitalwallet.account.service.DepositRequestConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class DepositRequestedConsumer extends EventConsumer<DepositRequestedEvent> {

    private final DepositRequestConsumerService depositRequestConsumerService;

    @KafkaListener(topics = "payment-events", groupId = "account-service-deposit-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return PaymentEventType.DEPOSIT_REQUESTED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(DepositRequestedEvent event) {
        return event.id() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, DepositRequestedEvent event) {
        return depositRequestConsumerService.handle(eventId, event);
    }
}
