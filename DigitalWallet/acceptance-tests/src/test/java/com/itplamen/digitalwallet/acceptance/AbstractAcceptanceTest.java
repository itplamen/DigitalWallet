package com.itplamen.digitalwallet.acceptance;

import com.itplamen.digitalwallet.acceptance.WalletApi.Balance;
import com.itplamen.digitalwallet.acceptance.WalletApi.Operation;
import com.itplamen.digitalwallet.acceptance.WalletApi.Transaction;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

abstract class AbstractAcceptanceTest {

    protected static final UUID ALICE = UUID.fromString("a0000000-0000-4000-8000-000000000001");
    protected static final UUID BOB = UUID.fromString("a0000000-0000-4000-8000-000000000002");
    protected static final UUID CAROL = UUID.fromString("a0000000-0000-4000-8000-000000000003");

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    protected static final WalletApi API;

    static {
        ComposeStack stack = new ComposeStack();
        stack.start();
        Runtime.getRuntime().addShutdownHook(new Thread(stack::stop));

        API = new WalletApi(stack);
        List.of(ALICE, BOB, CAROL).forEach(accountId ->
                await().atMost(TIMEOUT).until(() -> API.euroBalance(accountId).isPresent()));
    }

    protected BigDecimal balanceOf(UUID accountId) {
        return API.euroBalance(accountId).orElseThrow().available();
    }

    protected void assertCompleted(UUID operationId) {
        assertOutcome(operationId, new Operation("COMPLETED", null));
    }

    protected void assertFailed(UUID operationId, String reason) {
        assertOutcome(operationId, new Operation("FAILED", reason));
    }

    protected void assertSettledBalance(UUID accountId, BigDecimal expected) {
        await().atMost(TIMEOUT).untilAsserted(() -> {
            Balance balance = API.euroBalance(accountId).orElseThrow();
            assertThat(balance.available()).isEqualByComparingTo(expected);
            assertThat(balance.reserved()).isEqualByComparingTo("0");
        });
    }

    protected void assertInHistory(UUID accountId, UUID operationId, String type, String status) {
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(API.transactions(accountId)).contains(new Transaction(operationId, type, status)));
    }

    protected void assertNotInHistory(UUID accountId, UUID operationId) {
        assertThat(API.transactions(accountId)).extracting(Transaction::operationId).doesNotContain(operationId);
    }

    private void assertOutcome(UUID operationId, Operation expected) {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(API.operation(operationId)).contains(expected));
    }
}
