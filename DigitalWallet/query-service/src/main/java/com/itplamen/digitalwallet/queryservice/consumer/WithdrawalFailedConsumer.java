package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.payment.PaymentEventType;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalFailedEvent;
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
public class WithdrawalFailedConsumer extends EventConsumer<WithdrawalFailedEvent> {

    private final WithdrawalConsumerService consumerService;

    @KafkaListener(topics = "payment-events", groupId = "query-service-withdrawal-failed-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return PaymentEventType.WITHDRAWAL_FAILED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(WithdrawalFailedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, WithdrawalFailedEvent event) {
        return consumerService.handleFailed(eventId, event);
    }
}
