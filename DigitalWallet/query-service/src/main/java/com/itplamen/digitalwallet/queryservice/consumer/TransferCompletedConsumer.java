package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.queryservice.event.TransferCompletedEvent;
import com.itplamen.digitalwallet.queryservice.service.TransferCompletedConsumerService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class TransferCompletedConsumer extends EventConsumer<TransferCompletedEvent> {

    private static final String TRANSFER_COMPLETED = "TransferCompleted";

    private final TransferCompletedConsumerService transferCompletedConsumerService;

    @KafkaListener(topics = "transfer-events", groupId = "query-service-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return TRANSFER_COMPLETED;
    }

    @Override
    protected boolean hasRequiredId(TransferCompletedEvent event) {
        return event.transferId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, TransferCompletedEvent event) {
        return transferCompletedConsumerService.handle(eventId, event);
    }
}
