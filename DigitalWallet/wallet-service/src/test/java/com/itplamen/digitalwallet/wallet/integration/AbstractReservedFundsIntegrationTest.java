package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.service.WalletOutboxService;
import com.itplamen.digitalwallet.wallet.service.WithdrawalReservationService;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

abstract class AbstractReservedFundsIntegrationTest extends AbstractWalletKafkaIntegrationTest {

    @Autowired
    private WithdrawalReservationService withdrawalReservationService;
    @MockitoSpyBean
    protected WalletOutboxService walletOutboxService;

    protected final UUID eventId = UUID.randomUUID();
    protected final UUID paymentId = UUID.randomUUID();
    protected final UUID accountId = UUID.randomUUID();
    protected Wallet wallet;

    @BeforeEach
    void reserveFundsForTheWithdrawal() {
        wallet = createWallet(accountId, "EUR", "100");
        withdrawalReservationService.reserveFunds(
                        UUID.randomUUID(),
                        new PaymentAccountValidatedEvent(accountId, new BigDecimal("25.50"), "EUR", paymentId))
                .block(TIMEOUT);
    }

    protected void publishPaymentEvent(String eventType) {
        publishEvent("payment-events", eventType, paymentId, eventId,
                Map.of("paymentId", paymentId, "accountId", accountId, "amount", new BigDecimal("25.50"), "currency", "EUR"));
    }
}
