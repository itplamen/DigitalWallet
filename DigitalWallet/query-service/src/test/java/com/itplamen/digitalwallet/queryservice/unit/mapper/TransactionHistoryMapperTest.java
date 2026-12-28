package com.itplamen.digitalwallet.queryservice.unit.mapper;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;
import com.itplamen.digitalwallet.queryservice.mapper.TransactionHistoryMapper;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TransactionHistoryMapperTest {

    private final TransactionHistoryMapper mapper = new TransactionHistoryMapper();
    private final UUID eventId = UUID.randomUUID();
    private final UUID referenceId = UUID.randomUUID();
    private final UUID walletId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();
    private final UUID counterpartyAccountId = UUID.randomUUID();
    private final Instant occurredAt = Instant.parse("2026-01-01T10:00:00Z");

    @Test
    void mapsADebitToAnOutgoingTransfer() {
        TransactionHistory history = mapper.toDebit(eventId, transferMovement());

        assertThat(history.getType()).isEqualTo(TransactionType.P2P_OUT);
        assertThat(history.getReferenceId()).isEqualTo(referenceId);
        assertCommonFields(history);
        assertThat(history.getCounterpartyAccountId()).isEqualTo(counterpartyAccountId);
    }

    @Test
    void mapsACreditWithATransferIdToAnIncomingTransfer() {
        TransactionHistory history = mapper.toCredit(eventId, transferMovement());

        assertThat(history.getType()).isEqualTo(TransactionType.P2P_IN);
        assertThat(history.getReferenceId()).isEqualTo(referenceId);
        assertCommonFields(history);
    }

    @Test
    void mapsACreditWithAPaymentIdToADeposit() {
        WalletMovementEvent deposit = new WalletMovementEvent(
                null, referenceId, walletId, accountId, null, new BigDecimal("25.50"), "EUR", 3, new BigDecimal("125.50"), occurredAt);

        TransactionHistory history = mapper.toCredit(eventId, deposit);

        assertThat(history.getType()).isEqualTo(TransactionType.DEPOSIT);
        assertThat(history.getReferenceId()).isEqualTo(referenceId);
        assertThat(history.getCounterpartyAccountId()).isNull();
        assertCommonFields(history);
    }

    private void assertCommonFields(TransactionHistory history) {
        assertThat(history.getId()).isEqualTo(eventId);
        assertThat(history.getAccountId()).isEqualTo(accountId);
        assertThat(history.getWalletId()).isEqualTo(walletId);
        assertThat(history.getAmount()).isEqualByComparingTo("25.50");
        assertThat(history.getCurrency()).isEqualTo("EUR");
        assertThat(history.getStatus()).isEqualTo(TransactionState.COMPLETED);
        assertThat(history.getOccurredAt()).isEqualTo(occurredAt);
    }

    private WalletMovementEvent transferMovement() {
        return new WalletMovementEvent(
                referenceId, null, walletId, accountId, counterpartyAccountId, new BigDecimal("25.50"), "EUR", 3,
                new BigDecimal("125.50"), occurredAt);
    }
}
