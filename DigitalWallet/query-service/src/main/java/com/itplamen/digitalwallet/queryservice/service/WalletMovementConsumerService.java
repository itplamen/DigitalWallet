package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.mapper.TransactionHistoryMapper;
import com.itplamen.digitalwallet.queryservice.repository.TransactionHistoryRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class WalletMovementConsumerService {

    private static final String DEBITED_CONSUMER = "query-wallet-debited";
    private static final String CREDITED_CONSUMER = "query-wallet-credited";

    private final InboxMessageProcessor inboxMessageProcessor;
    private final WalletBalanceViewProjector walletBalanceViewProjector;
    private final TransactionHistoryRepository transactionHistoryRepository;
    private final TransactionHistoryMapper transactionHistoryMapper;

    public Mono<Void> handleDebited(UUID eventId, WalletMovementEvent event) {
        return inboxMessageProcessor.process(eventId, DEBITED_CONSUMER, () ->
                        project(event, transactionHistoryMapper.toDebit(eventId, event)))
                .then();
    }

    public Mono<Void> handleCredited(UUID eventId, WalletMovementEvent event) {
        return inboxMessageProcessor.process(eventId, CREDITED_CONSUMER, () ->
                        project(event, transactionHistoryMapper.toCredit(eventId, event)))
                .then();
    }

    private Mono<Void> project(WalletMovementEvent event, TransactionHistory history) {
        return transactionHistoryRepository.save(history)
                .then(Mono.defer(() -> walletBalanceViewProjector.apply(event, Instant.now())));
    }
}
