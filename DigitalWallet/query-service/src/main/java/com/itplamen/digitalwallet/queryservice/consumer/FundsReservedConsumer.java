package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.wallet.WalletEventType;
import com.itplamen.digitalwallet.contracts.wallet.WalletFundsEvent;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.queryservice.service.WalletFundsConsumerService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class FundsReservedConsumer extends EventConsumer<WalletFundsEvent> {

    private final WalletFundsConsumerService consumerService;

    @KafkaListener(topics = "wallet-events", groupId = "query-service-funds-reserved-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return WalletEventType.FUNDS_RESERVED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(WalletFundsEvent event) {
        return event.paymentId() != null && event.walletId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, WalletFundsEvent event) {
        return consumerService.handleReserved(eventId, event);
    }
}
