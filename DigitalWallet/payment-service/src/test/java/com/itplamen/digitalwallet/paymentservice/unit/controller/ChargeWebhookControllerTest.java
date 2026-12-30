package com.itplamen.digitalwallet.paymentservice.unit.controller;

import com.itplamen.digitalwallet.paymentservice.controller.ChargeWebhookController;
import com.itplamen.digitalwallet.paymentservice.dto.ChargeFailedWebhookRequest;
import com.itplamen.digitalwallet.paymentservice.dto.ChargeSucceededWebhookRequest;
import com.itplamen.digitalwallet.paymentservice.service.ChargeWebhookService;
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

@WebFluxTest(ChargeWebhookController.class)
@Import(WebhookSecretVerifier.class)
@TestPropertySource(properties = "payment.webhook.secret=test-secret")
class ChargeWebhookControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private ChargeWebhookService chargeWebhookService;

    private final ChargeSucceededWebhookRequest request =
            new ChargeSucceededWebhookRequest(UUID.randomUUID(), UUID.randomUUID());
    private final ChargeFailedWebhookRequest failedRequest =
            new ChargeFailedWebhookRequest(UUID.randomUUID(), UUID.randomUUID(), "AMOUNT_LIMIT_EXCEEDED");

    @Test
    void handsAnAuthenticatedChargeSucceededWebhookToTheService() {
        when(chargeWebhookService.handleChargeSucceeded(request)).thenReturn(Mono.empty());

        post("succeeded", request, "test-secret").expectStatus().isOk();

        verify(chargeWebhookService).handleChargeSucceeded(request);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "wrong-secret")
    void rejectsAChargeSucceededWebhookWithoutTheSecret(String secret) {
        post("succeeded", request, secret).expectStatus().isUnauthorized();

        verifyNoInteractions(chargeWebhookService);
    }

    @Test
    void handsAnAuthenticatedChargeFailedWebhookToTheService() {
        when(chargeWebhookService.handleChargeFailed(failedRequest)).thenReturn(Mono.empty());

        post("failed", failedRequest, "test-secret").expectStatus().isOk();

        verify(chargeWebhookService).handleChargeFailed(failedRequest);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "wrong-secret")
    void rejectsAChargeFailedWebhookWithoutTheSecret(String secret) {
        post("failed", failedRequest, secret).expectStatus().isUnauthorized();

        verifyNoInteractions(chargeWebhookService);
    }

    private WebTestClient.ResponseSpec post(String result, Object body, String secret) {
        return webTestClient.post().uri("/webhooks/charges/" + result)
                .headers(headers -> {
                    if (secret != null) {
                        headers.set("X-Webhook-Secret", secret);
                    }
                })
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .exchange();
    }
}
