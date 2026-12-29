package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.payment.PaymentEventType;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalCompletedEvent;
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
public class WithdrawalCompletedConsumer extends EventConsumer<WithdrawalCompletedEvent> {

    private final WithdrawalConsumerService consumerService;

    @KafkaListener(topics = "payment-events", groupId = "query-service-withdrawal-completed-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return PaymentEventType.WITHDRAWAL_COMPLETED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(WithdrawalCompletedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, WithdrawalCompletedEvent event) {
        return consumerService.handleCompleted(eventId, event);
    }
}
