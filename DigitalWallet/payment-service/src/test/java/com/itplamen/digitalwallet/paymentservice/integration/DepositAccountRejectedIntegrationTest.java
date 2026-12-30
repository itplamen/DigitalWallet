package com.itplamen.digitalwallet.paymentservice.integration;

import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;

class DepositAccountRejectedIntegrationTest extends PaymentAccountRejectedIntegrationTest {

    @Override
    protected PaymentType paymentType() {
        return PaymentType.DEPOSIT;
    }

    @Override
    protected String failureEventType() {
        return "DepositFailed";
    }
}
