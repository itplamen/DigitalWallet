package com.itplamen.digitalwallet.wallet.consumer;

import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.wallet.event.PayoutSucceededEvent;
import com.itplamen.digitalwallet.wallet.service.FundsCaptureService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class PayoutSucceededConsumer extends EventConsumer<PayoutSucceededEvent> {

    private static final String PAYOUT_SUCCEEDED = "PayoutSucceeded";

    private final FundsCaptureService fundsCaptureService;

    @KafkaListener(topics = "payment-events", groupId = "wallet-service-payout-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return PAYOUT_SUCCEEDED;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, PayoutSucceededEvent event) {
        return fundsCaptureService.captureFunds(eventId, event);
    }
}
