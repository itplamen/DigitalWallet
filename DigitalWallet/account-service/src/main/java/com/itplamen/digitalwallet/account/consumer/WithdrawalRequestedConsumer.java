package com.itplamen.digitalwallet.account.consumer;

import com.itplamen.digitalwallet.account.event.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.account.service.WithdrawalRequestConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class WithdrawalRequestedConsumer extends EventConsumer<WithdrawalRequestedEvent> {

    private static final String WITHDRAWAL_REQUESTED = "WithdrawalRequested";

    private final WithdrawalRequestConsumerService withdrawalRequestConsumerService;

    @KafkaListener(topics = "payment-events", groupId = "account-service-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return WITHDRAWAL_REQUESTED;
    }

    @Override
    protected boolean hasRequiredId(WithdrawalRequestedEvent event) {
        return event.id() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, WithdrawalRequestedEvent event) {
        return withdrawalRequestConsumerService.handle(eventId, event);
    }
}
