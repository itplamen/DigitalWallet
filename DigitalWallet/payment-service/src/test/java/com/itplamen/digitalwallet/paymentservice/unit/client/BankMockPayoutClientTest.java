package com.itplamen.digitalwallet.paymentservice.unit.client;

import com.itplamen.digitalwallet.paymentservice.StubBank;
import com.itplamen.digitalwallet.paymentservice.client.BankMockPayoutClient;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.test.StepVerifier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class BankMockPayoutClientTest {

    @Test
    void postsThePayoutWithAPerPaymentIdempotencyKeyAndAcceptsTheAcceptedResponse() {
        Payment payment = Payment.builder()
                .id(UUID.randomUUID())
                .amount(new BigDecimal("25.50"))
                .currency("EUR")
                .build();

        try (StubBank bank = new StubBank()) {
            BankMockPayoutClient client = new BankMockPayoutClient(WebClient.create(bank.url()));

            StepVerifier.create(client.requestPayout(payment)).verifyComplete();

            assertThat(bank.calls()).singleElement().satisfies(call -> {
                assertThat(call.method()).isEqualTo("POST");
                assertThat(call.path()).isEqualTo("/payouts");
                assertThat(call.idempotencyKey()).isEqualTo("payout-" + payment.getId());
                JsonNode body = JsonMapper.builder().build().readTree(call.body());
                assertThat(body.get("paymentId").asString()).isEqualTo(payment.getId().toString());
                assertThat(body.get("amount").decimalValue()).isEqualByComparingTo("25.50");
                assertThat(body.get("currency").asString()).isEqualTo("EUR");
            });
        }
    }
}
