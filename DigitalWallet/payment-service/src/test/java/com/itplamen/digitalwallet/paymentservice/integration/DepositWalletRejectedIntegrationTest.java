package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.event.DepositWalletRejectedEvent;
import com.itplamen.digitalwallet.paymentservice.service.DepositWalletRejectedConsumerService;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import reactor.core.publisher.Mono;

import java.util.UUID;

class DepositWalletRejectedIntegrationTest extends AbstractRejectedPaymentIntegrationTest {

    @Autowired
    private DepositWalletRejectedConsumerService consumerService;

    @ParameterizedTest
    @ValueSource(strings = {
            "WALLET_NOT_FOUND",
            "CURRENCY_MISMATCH",
            "INVALID_CURRENCY"})
    void failsTheDepositAndPublishesDepositFailed(String reason) {
        assertFailsThePaymentAndPublishesTheFailure(reason);
    }

    @Override
    protected PaymentType paymentType() {
        return PaymentType.DEPOSIT;
    }

    @Override
    protected String failureEventType() {
        return "DepositFailed";
    }

    @Override
    protected String topic() {
        return "wallet-events";
    }

    @Override
    protected String rejectionEventType() {
        return "DepositWalletRejected";
    }

    @Override
    protected String inboxConsumer() {
        return "payment-deposit-wallet-rejected";
    }

    @Override
    protected String sampleReason() {
        return "WALLET_NOT_FOUND";
    }

    @Override
    protected Mono<Void> handleRejection(UUID eventId, String reason) {
        return consumerService.handle(eventId, new DepositWalletRejectedEvent(payment.getId(), reason));
    }
}
