package com.itplamen.digitalwallet.acceptance;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

class TransferAcceptanceTest extends AbstractAcceptanceTest {

    private static final BigDecimal TRANSFER_LIMIT = new BigDecimal("5000");

    @Test
    void moneySentToAnotherCustomerArrivesInTheirWallet() {
        BigDecimal aliceBefore = balanceOf(ALICE);
        BigDecimal bobBefore = balanceOf(BOB);

        UUID transferId = API.transfer(ALICE, BOB, "25.50", "EUR");

        assertCompleted(transferId);
        assertSettledBalance(ALICE, aliceBefore.subtract(new BigDecimal("25.50")));
        assertSettledBalance(BOB, bobBefore.add(new BigDecimal("25.50")));
        assertInHistory(ALICE, transferId, "P2P_OUT", "COMPLETED");
        assertInHistory(BOB, transferId, "P2P_IN", "COMPLETED");
    }

    @Test
    void moneyCannotBeSentToAnUnknownAccount() {
        BigDecimal aliceBefore = balanceOf(ALICE);

        UUID transferId = API.transfer(ALICE, UUID.randomUUID(), "10", "EUR");

        assertFailed(transferId, "TARGET_ACCOUNT_NOT_FOUND");
        assertSettledBalance(ALICE, aliceBefore);
        assertNotInHistory(ALICE, transferId);
    }

    @Test
    void moreThanTheWalletHoldsCannotBeSent() {
        sendEverything(CAROL, ALICE);
        BigDecimal aliceBefore = balanceOf(ALICE);

        UUID transferId = API.transfer(CAROL, ALICE, "10", "EUR");

        assertFailed(transferId, "INSUFFICIENT_FUNDS");
        assertSettledBalance(CAROL, BigDecimal.ZERO);
        assertSettledBalance(ALICE, aliceBefore);
    }

    private void sendEverything(UUID source, UUID target) {
        while (balanceOf(source).signum() > 0) {
            BigDecimal amount = balanceOf(source).min(TRANSFER_LIMIT);
            BigDecimal sourceAfter = balanceOf(source).subtract(amount);
            BigDecimal targetAfter = balanceOf(target).add(amount);

            assertCompleted(API.transfer(source, target, amount.toPlainString(), "EUR"));

            assertSettledBalance(source, sourceAfter);
            assertSettledBalance(target, targetAfter);
        }
    }
}
