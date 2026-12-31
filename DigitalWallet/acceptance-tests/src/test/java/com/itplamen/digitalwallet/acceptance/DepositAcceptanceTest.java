package com.itplamen.digitalwallet.acceptance;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

class DepositAcceptanceTest extends AbstractAcceptanceTest {

    @Test
    void aChargedDepositIsAddedToTheWallet() {
        BigDecimal before = balanceOf(ALICE);

        UUID depositId = API.deposit(ALICE, "100", "EUR");

        assertCompleted(depositId);
        assertSettledBalance(ALICE, before.add(new BigDecimal("100")));
        assertInHistory(ALICE, depositId, "DEPOSIT", "COMPLETED");
    }

    @Test
    void anUnknownAccountCannotDeposit() {
        UUID depositId = API.deposit(UUID.randomUUID(), "100", "EUR");

        assertFailed(depositId, "ACCOUNT_NOT_FOUND");
    }

    @Test
    void aCurrencyWithoutAWalletCannotBeDeposited() {
        BigDecimal before = balanceOf(ALICE);

        UUID depositId = API.deposit(ALICE, "100", "USD");

        assertFailed(depositId, "CURRENCY_MISMATCH");
        assertSettledBalance(ALICE, before);
        assertNotInHistory(ALICE, depositId);
    }

    @Test
    void aDeclinedChargeAddsNothingToTheWallet() {
        BigDecimal before = balanceOf(ALICE);

        UUID depositId = API.deposit(ALICE, "1500", "EUR");

        assertFailed(depositId, "AMOUNT_LIMIT_EXCEEDED");
        assertSettledBalance(ALICE, before);
        assertNotInHistory(ALICE, depositId);
    }
}
