package com.itplamen.digitalwallet.paymentservice.consumer;

import com.itplamen.digitalwallet.paymentservice.event.WalletCreditedEvent;
import com.itplamen.digitalwallet.paymentservice.service.WalletCreditedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class WalletCreditedConsumer extends EventConsumer<WalletCreditedEvent> {

    private static final String WALLET_CREDITED = "WalletCredited";

    private final WalletCreditedConsumerService walletCreditedConsumerService;

    @KafkaListener(topics = "wallet-events", groupId = "payment-service-wallet-credited-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return WALLET_CREDITED;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, WalletCreditedEvent event) {
        if (event.paymentId() == null) {
            log.debug("Ignoring WalletCredited without payment ID (P2P credit) for event {}", eventId);
            return Mono.empty();
        }

        return walletCreditedConsumerService.handle(eventId, event);
    }
}
