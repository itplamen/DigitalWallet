package com.itplamen.digitalwallet.wallet.consumer;

import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import com.itplamen.digitalwallet.wallet.service.WalletService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class AccountsValidatedConsumer extends EventConsumer<WalletService.TransferEventPayload> {

    private static final String ACCOUNTS_VALIDATED = "AccountsValidated";

    private final WalletService walletService;

    @KafkaListener(topics = "account-events", groupId = "wallet-service-group")
    public Mono<Void> consume(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return ACCOUNTS_VALIDATED;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, WalletService.TransferEventPayload event) {
        return walletService.processAccountsValidated(eventId, event);
    }
}
