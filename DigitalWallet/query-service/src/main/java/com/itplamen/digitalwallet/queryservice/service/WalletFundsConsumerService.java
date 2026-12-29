package com.itplamen.digitalwallet.queryservice.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletFundsEvent;
import com.itplamen.digitalwallet.queryservice.projector.WalletBalanceViewProjector;
import com.itplamen.digitalwallet.queryservice.projector.WithdrawalHistoryProjector;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class WalletFundsConsumerService {

    private static final String RESERVED_CONSUMER = "query-funds-reserved";
    private static final String CAPTURED_CONSUMER = "query-funds-captured";
    private static final String RELEASED_CONSUMER = "query-funds-released";

    private final InboxMessageProcessor inboxMessageProcessor;
    private final WithdrawalHistoryProjector withdrawalHistoryProjector;
    private final WalletBalanceViewProjector walletBalanceViewProjector;

    public Mono<Void> handleReserved(UUID eventId, WalletFundsEvent event) {
        return inboxMessageProcessor.process(eventId, RESERVED_CONSUMER, () -> withdrawalHistoryProjector.reserved(event)
                        .then(Mono.defer(() -> walletBalanceViewProjector.applyFunds(event, event.amount(), Instant.now()))))
                .then();
    }

    public Mono<Void> handleCaptured(UUID eventId, WalletFundsEvent event) {
        return inboxMessageProcessor.process(eventId, CAPTURED_CONSUMER, () -> withdrawalHistoryProjector.captured(event)
                        .then(Mono.defer(() -> walletBalanceViewProjector.applyFunds(event, event.amount().negate(), Instant.now()))))
                .then();
    }

    public Mono<Void> handleReleased(UUID eventId, WalletFundsEvent event) {
        return inboxMessageProcessor.process(eventId, RELEASED_CONSUMER, () -> withdrawalHistoryProjector.released(event)
                        .then(Mono.defer(() -> walletBalanceViewProjector.applyFunds(event, event.amount().negate(), Instant.now()))))
                .then();
    }
}
