package com.itplamen.digitalwallet.wallet.consumer;

import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.service.WithdrawalReservationService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class WithdrawalAccountValidatedConsumer extends EventConsumer<PaymentAccountValidatedEvent> {

    private static final String WITHDRAWAL_ACCOUNT_VALIDATED = "WithdrawalAccountValidated";

    private final WithdrawalReservationService withdrawalReservationService;

    @KafkaListener(topics = "account-events", groupId = "wallet-service-withdrawal-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return WITHDRAWAL_ACCOUNT_VALIDATED;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, PaymentAccountValidatedEvent event) {
        return withdrawalReservationService.reserveFunds(eventId, event);
    }
}
