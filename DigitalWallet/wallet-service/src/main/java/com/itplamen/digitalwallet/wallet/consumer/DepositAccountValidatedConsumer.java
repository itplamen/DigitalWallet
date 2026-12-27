package com.itplamen.digitalwallet.wallet.consumer;

import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.service.DepositWalletValidationService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class DepositAccountValidatedConsumer extends EventConsumer<PaymentAccountValidatedEvent> {

    private static final String DEPOSIT_ACCOUNT_VALIDATED = "DepositAccountValidated";

    private final DepositWalletValidationService depositWalletValidationService;

    @KafkaListener(topics = "account-events", groupId = "wallet-service-deposit-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return DEPOSIT_ACCOUNT_VALIDATED;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, PaymentAccountValidatedEvent event) {
        return depositWalletValidationService.validateWallet(eventId, event);
    }
}
