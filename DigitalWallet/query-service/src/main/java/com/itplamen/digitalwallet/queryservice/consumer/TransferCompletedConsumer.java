package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.transfer.TransferCompletedEvent;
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
public class TransferCompletedConsumer extends EventConsumer<TransferCompletedEvent> {

    private final TransferConsumerService consumerService;

    @KafkaListener(topics = "transfer-events", groupId = "query-service-transfer-completed-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return TransferEventType.TRANSFER_COMPLETED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(TransferCompletedEvent event) {
        return event.transferId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, TransferCompletedEvent event) {
        return consumerService.handleCompleted(eventId, event);
    }
}
