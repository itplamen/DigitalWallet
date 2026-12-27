package com.itplamen.digitalwallet.wallet.consumer;

import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.wallet.event.DepositConfirmedEvent;
import com.itplamen.digitalwallet.wallet.service.DepositCreditService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class DepositConfirmedConsumer extends EventConsumer<DepositConfirmedEvent> {

    private static final String DEPOSIT_CONFIRMED = "DepositConfirmed";

    private final DepositCreditService depositCreditService;

    @KafkaListener(topics = "payment-events", groupId = "wallet-service-deposit-confirmed-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return DEPOSIT_CONFIRMED;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, DepositConfirmedEvent event) {
        return depositCreditService.creditWallet(eventId, event);
    }
}
