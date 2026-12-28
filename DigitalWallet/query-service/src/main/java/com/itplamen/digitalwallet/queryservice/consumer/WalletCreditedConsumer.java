package com.itplamen.digitalwallet.queryservice.consumer;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.contracts.wallet.WalletEventType;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.queryservice.service.WalletMovementConsumerService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class WalletCreditedConsumer extends EventConsumer<WalletMovementEvent> {

    private final WalletMovementConsumerService consumerService;

    @KafkaListener(topics = "wallet-events", groupId = "query-service-wallet-credited-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return WalletEventType.WALLET_CREDITED.getEventType();
    }

    @Override
    protected boolean hasRequiredId(WalletMovementEvent event) {
        return event.walletId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, WalletMovementEvent event) {
        return consumerService.handleCredited(eventId, event);
    }
}
