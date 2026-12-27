package com.itplamen.digitalwallet.paymentservice.consumer;

import com.itplamen.digitalwallet.paymentservice.event.DepositWalletValidatedEvent;
import com.itplamen.digitalwallet.paymentservice.service.DepositWalletValidatedConsumerService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class DepositWalletValidatedConsumer extends EventConsumer<DepositWalletValidatedEvent> {

    private static final String DEPOSIT_WALLET_VALIDATED = "DepositWalletValidated";

    private final DepositWalletValidatedConsumerService depositWalletValidatedConsumerService;

    @KafkaListener(topics = "wallet-events", groupId = "payment-service-deposit-wallet-validated-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return DEPOSIT_WALLET_VALIDATED;
    }

    @Override
    protected boolean hasRequiredId(DepositWalletValidatedEvent event) {
        return event.paymentId() != null;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, DepositWalletValidatedEvent event) {
        return depositWalletValidatedConsumerService.handle(eventId, event);
    }
}
