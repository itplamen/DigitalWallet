package com.itplamen.digitalwallet.acceptance;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

final class WalletApi {

    private final HttpClient httpClient = HttpClient.newHttpClient();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final ComposeStack stack;

    WalletApi(ComposeStack stack) {
        this.stack = stack;
    }

    UUID openAccount() {
        return post(stack.accountUrl() + "/api/v1/accounts", "id", Map.of("accountNumber", "ACC-" + UUID.randomUUID()));
    }

    UUID transfer(UUID sourceAccountId, UUID targetAccountId, String amount, String currency) {
        return post(stack.transferUrl() + "/api/v1/transfers", "transferId", Map.of(
                "sourceAccountId", sourceAccountId,
                "targetAccountId", targetAccountId,
                "amount", new BigDecimal(amount),
                "currency", currency));
    }

    UUID deposit(UUID accountId, String amount, String currency) {
        return post(stack.paymentUrl() + "/api/v1/deposits", "depositId", payment(accountId, amount, currency));
    }

    UUID withdraw(UUID accountId, String amount, String currency) {
        return post(stack.paymentUrl() + "/api/v1/withdrawals", "withdrawalId", payment(accountId, amount, currency));
    }

    Optional<Operation> operation(UUID operationId) {
        HttpResponse<String> response = get(stack.queryUrl() + "/api/v1/operations/" + operationId);
        if (response.statusCode() == 404) {
            return Optional.empty();
        }

        JsonNode json = body(response, 200);
        JsonNode reason = json.get("failureReason");
        return Optional.of(new Operation(
                json.get("status").asString(), reason == null || reason.isNull() ? null : reason.asString()));
    }

    Optional<Balance> euroBalance(UUID accountId) {
        JsonNode balances = body(get(stack.queryUrl() + "/api/v1/balances?accountId=" + accountId), 200);
        for (JsonNode balance : balances) {
            if ("EUR".equals(balance.get("currency").asString())) {
                return Optional.of(new Balance(
                        balance.get("available").decimalValue(), balance.get("reserved").decimalValue()));
            }
        }
        return Optional.empty();
    }

    List<Transaction> transactions(UUID accountId) {
        List<Transaction> transactions = new ArrayList<>();
        for (JsonNode json : body(get(stack.queryUrl() + "/api/v1/transactions?size=100&accountId=" + accountId), 200)) {
            JsonNode operationId = json.get("operationId");
            if (!operationId.isNull()) {
                transactions.add(new Transaction(
                        UUID.fromString(operationId.asString()),
                        json.get("type").asString(),
                        json.get("status").asString()));
            }
        }
        return transactions;
    }

    private Map<String, Object> payment(UUID accountId, String amount, String currency) {
        return Map.of("accountId", accountId, "amount", new BigDecimal(amount), "currency", currency);
    }

    private UUID post(String url, String idField, Map<String, Object> body) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)))
                .build();

        return UUID.fromString(body(send(request), 201).get(idField).asString());
    }

    private HttpResponse<String> get(String url) {
        return send(HttpRequest.newBuilder(URI.create(url)).build());
    }

    private JsonNode body(HttpResponse<String> response, int expectedStatus) {
        assertThat(response.statusCode()).as(response.body()).isEqualTo(expectedStatus);
        return objectMapper.readTree(response.body());
    }

    private HttpResponse<String> send(HttpRequest request) {
        try {
            return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    record Operation(String status, String failureReason) { }

    record Balance(BigDecimal available, BigDecimal reserved) { }

    record Transaction(UUID operationId, String type, String status) { }
}
