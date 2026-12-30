package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.payment.PaymentEventType;
import com.itplamen.digitalwallet.contracts.payment.DepositCompletedEvent;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.queryservice.service.DepositConsumerService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class DepositCompletedConsumer extends EventConsumer<DepositCompletedEvent> {

    private final DepositConsumerService consumerService;

    @KafkaListener(topics = "payment-events", groupId = "query-service-deposit-completed-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return PaymentEventType.DEPOSIT_COMPLETED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(DepositCompletedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, DepositCompletedEvent event) {
        return consumerService.handleCompleted(eventId, event);
    }
}
