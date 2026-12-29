package com.itplamen.digitalwallet.bankmockservice.integration;

import com.itplamen.digitalwallet.bankmockservice.client.PaymentWebhookClient;
import com.itplamen.digitalwallet.bankmockservice.dto.PayoutResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@AutoConfigureWebTestClient
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "bank-mock.webhook.delay=0s")
class PayoutControllerIntegrationTest {

    @Autowired
    private WebTestClient webTestClient;
    @MockitoBean
    private PaymentWebhookClient paymentWebhookClient;

    @Test
    void acceptsThePayoutWithAPayoutIdAndLaterReportsSuccess() {
        UUID paymentId = UUID.randomUUID();
        when(paymentWebhookClient.notifyPayoutSucceeded(any(), eq(paymentId))).thenReturn(Mono.empty());

        PayoutResponse response = webTestClient.post().uri("/payouts")
                .header("Idempotency-Key", "payout-" + paymentId)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("paymentId", paymentId, "amount", new BigDecimal("25.50"), "currency", "EUR"))
                .exchange()
                .expectStatus().isAccepted()
                .expectBody(PayoutResponse.class)
                .returnResult().getResponseBody();

        assertThat(response.payoutId()).isNotNull();
        verify(paymentWebhookClient, timeout(Duration.ofSeconds(10).toMillis()))
                .notifyPayoutSucceeded(response.payoutId(), paymentId);
    }
}
