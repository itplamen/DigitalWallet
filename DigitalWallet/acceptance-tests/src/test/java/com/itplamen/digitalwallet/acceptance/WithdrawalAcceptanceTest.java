package com.itplamen.digitalwallet.acceptance;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

class WithdrawalAcceptanceTest extends AbstractAcceptanceTest {

    @Test
    void aPaidOutWithdrawalLeavesTheWallet() {
        BigDecimal before = balanceOf(BOB);

        UUID withdrawalId = API.withdraw(BOB, "100", "EUR");

        assertCompleted(withdrawalId);
        assertInHistory(BOB, withdrawalId, "WITHDRAWAL", "COMPLETED");
        assertSettledBalance(BOB, before.subtract(new BigDecimal("100")));
    }

    @Test
    void anUnknownAccountCannotWithdraw() {
        UUID withdrawalId = API.withdraw(UUID.randomUUID(), "100", "EUR");

        assertFailed(withdrawalId, "ACCOUNT_NOT_FOUND");
    }

    @Test
    void aNewAccountWithoutAWalletCannotWithdraw() {
        UUID accountId = API.openAccount();

        UUID withdrawalId = API.withdraw(accountId, "100", "EUR");

        assertFailed(withdrawalId, "WALLET_NOT_FOUND");
        assertNotInHistory(accountId, withdrawalId);
    }

    @Test
    void aRejectedPayoutReturnsTheMoneyToTheWallet() {
        BigDecimal before = balanceOf(BOB);

        UUID withdrawalId = API.withdraw(BOB, "1500", "EUR");

        assertFailed(withdrawalId, "AMOUNT_LIMIT_EXCEEDED");
        assertInHistory(BOB, withdrawalId, "WITHDRAWAL", "FAILED");
        assertSettledBalance(BOB, before);
    }
}
