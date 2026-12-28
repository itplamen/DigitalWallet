package com.itplamen.digitalwallet.queryservice.unit.projector;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.queryservice.entity.TransactionHistory;
import com.itplamen.digitalwallet.queryservice.entity.TransactionState;
import com.itplamen.digitalwallet.queryservice.entity.TransactionType;
import com.itplamen.digitalwallet.queryservice.repository.TransactionHistoryRepository;
import com.itplamen.digitalwallet.queryservice.projector.TransactionHistoryProjector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionHistoryProjectorTest {

    @Mock
    private TransactionHistoryRepository transactionHistoryRepository;

    private TransactionHistoryProjector projector;
    private final UUID eventId = UUID.randomUUID();
    private final UUID referenceId = UUID.randomUUID();
    private final UUID walletId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();
    private final UUID counterpartyAccountId = UUID.randomUUID();
    private final Instant occurredAt = Instant.parse("2026-01-01T10:00:00Z");

    @BeforeEach
    void setUp() {
        projector = new TransactionHistoryProjector(transactionHistoryRepository);
        when(transactionHistoryRepository.save(any(TransactionHistory.class))).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
    }

    @Test
    void savesADebitAsAnOutgoingTransfer() {
        StepVerifier.create(projector.debited(eventId, transferMovement())).verifyComplete();

        TransactionHistory history = savedHistory();
        assertThat(history.getType()).isEqualTo(TransactionType.P2P_OUT);
        assertThat(history.getReferenceId()).isEqualTo(referenceId);
        assertThat(history.getCounterpartyAccountId()).isEqualTo(counterpartyAccountId);
        assertCommonFields(history);
    }

    @Test
    void savesACreditWithATransferIdAsAnIncomingTransfer() {
        StepVerifier.create(projector.credited(eventId, transferMovement())).verifyComplete();

        TransactionHistory history = savedHistory();
        assertThat(history.getType()).isEqualTo(TransactionType.P2P_IN);
        assertThat(history.getReferenceId()).isEqualTo(referenceId);
        assertCommonFields(history);
    }

    @Test
    void savesACreditWithAPaymentIdAsADeposit() {
        WalletMovementEvent deposit = new WalletMovementEvent(
                null, referenceId, walletId, accountId, null, new BigDecimal("25.50"), "EUR", 3, new BigDecimal("125.50"), occurredAt);

        StepVerifier.create(projector.credited(eventId, deposit)).verifyComplete();

        TransactionHistory history = savedHistory();
        assertThat(history.getType()).isEqualTo(TransactionType.DEPOSIT);
        assertThat(history.getReferenceId()).isEqualTo(referenceId);
        assertThat(history.getCounterpartyAccountId()).isNull();
        assertCommonFields(history);
    }

    private TransactionHistory savedHistory() {
        ArgumentCaptor<TransactionHistory> captor = ArgumentCaptor.forClass(TransactionHistory.class);
        verify(transactionHistoryRepository).save(captor.capture());
        return captor.getValue();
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
