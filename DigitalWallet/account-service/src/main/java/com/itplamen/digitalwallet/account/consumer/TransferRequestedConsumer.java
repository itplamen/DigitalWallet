package com.itplamen.digitalwallet.account.consumer;

import com.itplamen.digitalwallet.account.event.TransferRequestedEvent;
import com.itplamen.digitalwallet.account.service.TransferRequestConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class TransferRequestedConsumer extends EventConsumer<TransferRequestedEvent> {

    private static final String TRANSFER_REQUESTED = "TransferRequested";

    private final TransferRequestConsumerService transferRequestConsumerService;

    @KafkaListener(topics = "transfer-events", groupId = "account-service-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return TRANSFER_REQUESTED;
    }

    @Override
    protected boolean hasRequiredId(TransferRequestedEvent event) {
        return event.id() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, TransferRequestedEvent event) {
        return transferRequestConsumerService.handle(eventId, event);
    }
}
