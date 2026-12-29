package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.event.FundsReservationFailedEvent;
import com.itplamen.digitalwallet.paymentservice.service.FundsReservationFailedConsumerService;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import reactor.core.publisher.Mono;

import java.util.UUID;

class FundsReservationFailedIntegrationTest extends AbstractRejectedWithdrawalIntegrationTest {

    @Autowired
    private FundsReservationFailedConsumerService consumerService;

    @ParameterizedTest
    @ValueSource(strings = {"WALLET_NOT_FOUND", "CURRENCY_MISMATCH", "INSUFFICIENT_FUNDS"})
    void failsThePaymentAndPublishesWithdrawalFailed(String reason) {
        assertFailsThePaymentAndPublishesWithdrawalFailed(reason);
    }

    @Override
    protected String topic() {
        return "wallet-events";
    }

    @Override
    protected String rejectionEventType() {
        return "FundsReservationFailed";
    }

    @Override
    protected String inboxConsumer() {
        return "payment-funds-reservation-failed";
    }

    @Override
    protected String sampleReason() {
        return "INSUFFICIENT_FUNDS";
    }

    @Override
    protected Mono<Void> handleRejection(UUID eventId, String reason) {
        return consumerService.handle(eventId, new FundsReservationFailedEvent(payment.getId(), reason));
    }
}
