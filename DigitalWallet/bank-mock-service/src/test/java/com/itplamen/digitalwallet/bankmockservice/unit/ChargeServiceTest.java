package com.itplamen.digitalwallet.bankmockservice.unit;

import com.itplamen.digitalwallet.bankmockservice.client.PaymentWebhookClient;
import com.itplamen.digitalwallet.bankmockservice.dto.ChargeRequest;
import com.itplamen.digitalwallet.bankmockservice.service.ChargeService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ChargeServiceTest {

    private static final long WAIT_MILLIS = 5_000;

    @Mock
    private PaymentWebhookClient paymentWebhookClient;

    private ChargeService chargeService;
    private final UUID paymentId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        chargeService = new ChargeService(paymentWebhookClient, Duration.ZERO, new BigDecimal("1000"));
    }

    @Test
    void reportsADeclineForAnAmountAboveTheLimit() {
        when(paymentWebhookClient.notifyChargeFailed(any(), any(), any())).thenReturn(Mono.empty());

        UUID chargeId = chargeService.accept("key-1", request("1000.01")).chargeId();

        verify(paymentWebhookClient, timeout(WAIT_MILLIS))
                .notifyChargeFailed(chargeId, paymentId, "AMOUNT_LIMIT_EXCEEDED");
        verifyNoMoreInteractions(paymentWebhookClient);
    }

    @Test
    void reportsSuccessForAnAmountAtTheLimit() {
        when(paymentWebhookClient.notifyChargeSucceeded(any(), any())).thenReturn(Mono.empty());

        UUID chargeId = chargeService.accept("key-1", request("1000")).chargeId();

        verify(paymentWebhookClient, timeout(WAIT_MILLIS)).notifyChargeSucceeded(chargeId, paymentId);
        verifyNoMoreInteractions(paymentWebhookClient);
    }

    private ChargeRequest request(String amount) {
        return new ChargeRequest(paymentId, new BigDecimal(amount), "EUR");
    }
}
