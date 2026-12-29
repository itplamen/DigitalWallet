package com.itplamen.digitalwallet.paymentservice.unit.controller;

import com.itplamen.digitalwallet.paymentservice.controller.PayoutWebhookController;
import com.itplamen.digitalwallet.paymentservice.dto.PayoutSucceededWebhookRequest;
import com.itplamen.digitalwallet.paymentservice.service.PayoutWebhookService;
import com.itplamen.digitalwallet.paymentservice.service.WebhookSecretVerifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import java.util.UUID;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@WebFluxTest(PayoutWebhookController.class)
@Import(WebhookSecretVerifier.class)
@TestPropertySource(properties = "payment.webhook.secret=test-secret")
class PayoutWebhookControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private PayoutWebhookService payoutWebhookService;

    private final PayoutSucceededWebhookRequest request =
            new PayoutSucceededWebhookRequest(UUID.randomUUID(), UUID.randomUUID());

    @Test
    void handsAnAuthenticatedPayoutSucceededWebhookToTheService() {
        when(payoutWebhookService.handlePayoutSucceeded(request)).thenReturn(Mono.empty());

        post("test-secret").expectStatus().isOk();

        verify(payoutWebhookService).handlePayoutSucceeded(request);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "wrong-secret")
    void rejectsAPayoutSucceededWebhookWithoutTheSecret(String secret) {
        post(secret).expectStatus().isUnauthorized();

        verifyNoInteractions(payoutWebhookService);
    }

    private WebTestClient.ResponseSpec post(String secret) {
        return webTestClient.post().uri("/webhooks/payouts/succeeded")
                .headers(headers -> {
                    if (secret != null) {
                        headers.set("X-Webhook-Secret", secret);
                    }
                })
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange();
    }
}
