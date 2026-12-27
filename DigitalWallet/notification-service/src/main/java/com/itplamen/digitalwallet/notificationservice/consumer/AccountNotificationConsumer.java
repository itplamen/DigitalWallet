package com.itplamen.digitalwallet.notificationservice.consumer;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.itplamen.digitalwallet.notificationservice.service.NotificationDeliveryService;
import com.itplamen.digitalwallet.platform.messaging.consumer.EventConsumer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class AccountNotificationConsumer extends EventConsumer<AccountNotificationConsumer.AccountCreatedEvent> {

    private static final String ACCOUNT_CREATED = "AccountCreated";

    private final NotificationDeliveryService notificationDeliveryService;

    @KafkaListener(topics = "account-events", groupId = "notification-service-group")
    public Mono<Void> consumeAccountEvent(ConsumerRecord<String, String> record) {
        return process(record);
    }

    @Override
    protected String eventType() {
        return ACCOUNT_CREATED;
    }

    @Override
    protected Mono<Void> handle(UUID eventId, AccountCreatedEvent event) {
        return notificationDeliveryService.processAccountCreated(
                eventId,
                new NotificationDeliveryService.AccountCreatedEvent(event.accountId(), event.email(), event.name()));
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AccountCreatedEvent(UUID accountId, String email, String name) { }
}
