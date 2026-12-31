package com.itplamen.digitalwallet.platform.outbox.worker;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.producer.KafkaEventProducer;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.UUID;

@Slf4j
@RequiredArgsConstructor
public class OutboxPoller {

    private static final int BATCH_SIZE = 50;

    private final OutboxMessageRepository outboxMessageRepository;
    private final KafkaEventProducer kafkaEventProducer;
    private final String topic;

    @Scheduled(fixedDelay = 2000)
    public Mono<Void> pollAndPublishEvents() {
        return outboxMessageRepository.findUnpublished(BATCH_SIZE)
                .flatMap(message -> kafkaEventProducer.publish(
                                topic,
                                message.getAggregateId(),
                                message.getPayload().asString(),
                                message.getEventType(),
                                message.getId().toString())
                        .thenReturn(message))
                .collectList()
                .filter(messages -> !messages.isEmpty())
                .flatMap(messages -> {
                    List<UUID> messageIds = messages.stream().map(OutboxMessage::getId).toList();
                    return outboxMessageRepository.markAsPublished(messageIds)
                            .doOnSuccess(count -> log.info("Published and marked {} outbox messages for topic {}", count, topic));
                })
                .doOnError(error -> log.error("Failed to relay outbox messages to topic {}", topic, error))
                .then();
    }
}
