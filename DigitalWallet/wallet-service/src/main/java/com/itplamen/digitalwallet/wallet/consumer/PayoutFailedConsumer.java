package com.itplamen.digitalwallet.wallet.consumer;

import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.wallet.event.PayoutFailedEvent;
import com.itplamen.digitalwallet.wallet.service.FundsReleaseService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class PayoutFailedConsumer extends EventConsumer<PayoutFailedEvent> {

    private static final String PAYOUT_FAILED = "PayoutFailed";

    private final FundsReleaseService fundsReleaseService;

    @KafkaListener(topics = "payment-events", groupId = "wallet-service-payout-failed-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return PAYOUT_FAILED;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, PayoutFailedEvent event) {
        return fundsReleaseService.releaseFunds(eventId, event);
    }
}
