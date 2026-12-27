package com.itplamen.digitalwallet.paymentservice.consumer;

import com.itplamen.digitalwallet.paymentservice.event.DepositWalletRejectedEvent;
import com.itplamen.digitalwallet.paymentservice.service.DepositWalletRejectedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class DepositWalletRejectedConsumer extends EventConsumer<DepositWalletRejectedEvent> {

    private static final String DEPOSIT_WALLET_REJECTED = "DepositWalletRejected";

    private final DepositWalletRejectedConsumerService depositWalletRejectedConsumerService;

    @KafkaListener(topics = "wallet-events", groupId = "payment-service-deposit-wallet-rejected-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return DEPOSIT_WALLET_REJECTED;
    }

    @Override
    protected boolean hasRequiredId(DepositWalletRejectedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, DepositWalletRejectedEvent event) {
        return depositWalletRejectedConsumerService.handle(eventId, event);
    }
}
