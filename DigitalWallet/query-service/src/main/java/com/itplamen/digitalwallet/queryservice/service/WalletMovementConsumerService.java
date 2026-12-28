package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.projector.TransactionHistoryProjector;
import com.itplamen.digitalwallet.queryservice.projector.WalletBalanceViewProjector;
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
    private final TransactionHistoryProjector transactionHistoryProjector;
    private final WalletBalanceViewProjector walletBalanceViewProjector;

    public Mono<Void> handleDebited(UUID eventId, WalletMovementEvent event) {
        return inboxMessageProcessor.process(eventId, DEBITED_CONSUMER, () -> transactionHistoryProjector.debited(eventId, event)
                        .then(Mono.defer(() -> walletBalanceViewProjector.apply(event, Instant.now()))))
                .then();
    }

    public Mono<Void> handleCredited(UUID eventId, WalletMovementEvent event) {
        return inboxMessageProcessor.process(eventId, CREDITED_CONSUMER, () -> transactionHistoryProjector.credited(eventId, event)
                        .then(Mono.defer(() -> walletBalanceViewProjector.apply(event, Instant.now()))))
                .then();
    }
}
