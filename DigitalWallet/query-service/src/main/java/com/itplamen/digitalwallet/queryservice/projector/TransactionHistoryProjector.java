package com.itplamen.digitalwallet.queryservice.projector;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;
import com.itplamen.digitalwallet.queryservice.repository.TransactionHistoryRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class TransactionHistoryProjector {

    private final TransactionHistoryRepository transactionHistoryRepository;

    public Mono<Void> debited(UUID eventId, WalletMovementEvent event) {
        return save(eventId, TransactionType.P2P_OUT, event);
    }

    public Mono<Void> credited(UUID eventId, WalletMovementEvent event) {
        TransactionType type = event.transferId() != null ? TransactionType.P2P_IN : TransactionType.DEPOSIT;
        return save(eventId, type, event);
    }

    private Mono<Void> save(UUID eventId, TransactionType type, WalletMovementEvent event) {
        TransactionHistory history = TransactionHistory.builder()
                .id(eventId)
                .accountId(event.accountId())
                .walletId(event.walletId())
                .type(type)
                .amount(event.amount())
                .currency(event.currency())
                .status(TransactionState.COMPLETED)
                .counterpartyAccountId(event.counterpartyAccountId())
                .referenceId(event.transferId() != null ? event.transferId() : event.paymentId())
                .occurredAt(event.occurredAt())
                .build();

        return transactionHistoryRepository.save(history).then();
    }
}
