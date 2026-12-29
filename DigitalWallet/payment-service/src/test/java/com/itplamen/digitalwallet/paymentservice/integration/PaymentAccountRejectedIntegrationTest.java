package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.event.PaymentAccountRejectedEvent;
import com.itplamen.digitalwallet.paymentservice.service.PaymentAccountRejectedConsumerService;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import reactor.core.publisher.Mono;

import java.util.UUID;

class PaymentAccountRejectedIntegrationTest extends AbstractRejectedWithdrawalIntegrationTest {

    @Autowired
    private PaymentAccountRejectedConsumerService consumerService;

    @ParameterizedTest
    @ValueSource(strings = {
            "ACCOUNT_NOT_FOUND",
            "ACCOUNT_ACCOUNT_SUSPENDED",
            "ACCOUNT_ACCOUNT_CLOSED",
            "ACCOUNT_KYC_NOT_CHECKED",
            "PAYMENT_LIMIT_EXCEEDED"})
    void failsThePaymentAndPublishesWithdrawalFailed(String reason) {
        assertFailsThePaymentAndPublishesWithdrawalFailed(reason);
    }

    @Override
    protected String topic() {
        return "account-events";
    }

    @Override
    protected String rejectionEventType() {
        return "PaymentAccountRejected";
    }

    @Override
    protected String inboxConsumer() {
        return "payment-account-rejected";
    }

    @Override
    protected String sampleReason() {
        return "ACCOUNT_NOT_FOUND";
    }

    @Override
    protected Mono<Void> handleRejection(UUID eventId, String reason) {
        return consumerService.handle(eventId, new PaymentAccountRejectedEvent(payment.getId(), reason));
    }
}
