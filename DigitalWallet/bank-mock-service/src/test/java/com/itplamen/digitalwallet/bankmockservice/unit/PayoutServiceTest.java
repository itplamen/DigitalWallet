package com.itplamen.digitalwallet.bankmockservice.unit;

import com.itplamen.digitalwallet.bankmockservice.client.PaymentWebhookClient;
import com.itplamen.digitalwallet.bankmockservice.dto.PayoutRequest;
import com.itplamen.digitalwallet.bankmockservice.service.PayoutService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PayoutServiceTest {

    @Mock
    private PaymentWebhookClient paymentWebhookClient;

    private PayoutService payoutService;
    private final PayoutRequest request = new PayoutRequest(UUID.randomUUID(), new BigDecimal("25.50"), "EUR");

    @BeforeEach
    void setUp() {
        payoutService = new PayoutService(paymentWebhookClient, Duration.ZERO, new BigDecimal("1000"));
        when(paymentWebhookClient.notifyPayoutSucceeded(any(), any())).thenReturn(Mono.empty());
    }

    @Test
    void returnsTheSamePayoutIdAndNotifiesOnceForARepeatedIdempotencyKey() {
        UUID first = payoutService.accept("key-1", request).payoutId();
        UUID second = payoutService.accept("key-1", request).payoutId();

        assertThat(second).isEqualTo(first);
        verify(paymentWebhookClient, times(1)).notifyPayoutSucceeded(first, request.paymentId());
    }
}
