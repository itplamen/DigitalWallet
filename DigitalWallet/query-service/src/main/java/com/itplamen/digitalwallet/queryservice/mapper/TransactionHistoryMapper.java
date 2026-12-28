package com.itplamen.digitalwallet.queryservice.mapper;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class TransactionHistoryMapper {

    public TransactionHistory toDebit(UUID eventId, WalletMovementEvent event) {
        return toHistory(eventId, TransactionType.P2P_OUT, event);
    }

    public TransactionHistory toCredit(UUID eventId, WalletMovementEvent event) {
        TransactionType type = event.transferId() != null ? TransactionType.P2P_IN : TransactionType.DEPOSIT;
        return toHistory(eventId, type, event);
    }

    private TransactionHistory toHistory(UUID eventId, TransactionType type, WalletMovementEvent event) {
        return TransactionHistory.builder()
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
    }
}
