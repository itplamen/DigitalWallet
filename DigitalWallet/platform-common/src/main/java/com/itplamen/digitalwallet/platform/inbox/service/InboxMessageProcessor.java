package com.itplamen.digitalwallet.platform.inbox.service;

import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;

@RequiredArgsConstructor
public class InboxMessageProcessor {

    private final InboxMessageRepository inboxMessageRepository;
    private final TransactionalOperator transactionalOperator;

    public <T> Mono<T> process(UUID eventId, String consumer, Supplier<Mono<T>> operation) {
        return inboxMessageRepository.insert(eventId, consumer, Instant.now())
                .flatMap(inserted -> inserted == 0
                        ? Mono.<T>empty()
                        : Mono.defer(operation))
                .as(transactionalOperator::transactional);
    }
}
