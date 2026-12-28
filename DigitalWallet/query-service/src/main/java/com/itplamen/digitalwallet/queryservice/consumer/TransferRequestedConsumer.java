package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.transfer.TransferRequestedEvent;
import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.queryservice.service.TransferConsumerService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class TransferRequestedConsumer extends EventConsumer<TransferRequestedEvent> {

    private final TransferConsumerService consumerService;

    @KafkaListener(topics = "transfer-events", groupId = "query-service-transfer-requested-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return TransferEventType.TRANSFER_REQUESTED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(TransferRequestedEvent event) {
        return event.id() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, TransferRequestedEvent event) {
        return consumerService.handleRequested(eventId, event);
    }
}
