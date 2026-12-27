package com.itplamen.digitalwallet.paymentservice.consumer;

import com.itplamen.digitalwallet.paymentservice.event.PaymentAccountRejectedEvent;
import com.itplamen.digitalwallet.paymentservice.service.PaymentAccountRejectedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class PaymentAccountRejectedConsumer extends EventConsumer<PaymentAccountRejectedEvent> {

    private static final String PAYMENT_ACCOUNT_REJECTED = "PaymentAccountRejected";

    private final PaymentAccountRejectedConsumerService paymentAccountRejectedConsumerService;

    @KafkaListener(topics = "account-events", groupId = "payment-service-account-rejected-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return PAYMENT_ACCOUNT_REJECTED;
    }

    @Override
    protected boolean hasRequiredId(PaymentAccountRejectedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, PaymentAccountRejectedEvent event) {
        return paymentAccountRejectedConsumerService.handle(eventId, event);
    }
}
