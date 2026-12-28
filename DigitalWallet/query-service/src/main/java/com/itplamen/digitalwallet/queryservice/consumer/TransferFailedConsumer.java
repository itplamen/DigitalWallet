package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.transfer.TransferFailedEvent;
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
public class TransferFailedConsumer extends EventConsumer<TransferFailedEvent> {

    private final TransferConsumerService consumerService;

    @KafkaListener(topics = "transfer-events", groupId = "query-service-transfer-failed-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return TransferEventType.TRANSFER_FAILED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(TransferFailedEvent event) {
        return event.transferId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, TransferFailedEvent event) {
        return consumerService.handleFailed(eventId, event);
    }
}
