package com.itplamen.digitalwallet.acceptance;

import org.testcontainers.containers.ComposeContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;

final class ComposeStack {

    private static final String DB_PASSWORD = "acceptance-password";

    private static final List<String> APPLICATION_SERVICES = List.of(
            "account-service", "transfer-service", "wallet-service", "payment-service", "query-service",
            "bank-mock-service");

    private final int accountPort = freePort();
    private final int transferPort = freePort();
    private final int paymentPort = freePort();
    private final int queryPort = freePort();

    private final ComposeContainer compose = new ComposeContainer(new File("../compose.yaml"))
            .withBuild(true)
            .withEnv("POSTGRES_PASSWORD", DB_PASSWORD)
            .withEnv("ACCOUNT_DB_PASSWORD", DB_PASSWORD)
            .withEnv("TRANSFER_DB_PASSWORD", DB_PASSWORD)
            .withEnv("WALLET_DB_PASSWORD", DB_PASSWORD)
            .withEnv("PAYMENT_DB_PASSWORD", DB_PASSWORD)
            .withEnv("NOTIFICATION_DB_PASSWORD", DB_PASSWORD)
            .withEnv("ACCOUNT_SERVICE_PORT", String.valueOf(accountPort))
            .withEnv("TRANSFER_SERVICE_PORT", String.valueOf(transferPort))
            .withEnv("PAYMENT_SERVICE_PORT", String.valueOf(paymentPort))
            .withEnv("QUERY_SERVICE_PORT", String.valueOf(queryPort))
            .withEnv("WALLET_SERVICE_PORT", String.valueOf(freePort()))
            .withEnv("BANK_MOCK_PORT", String.valueOf(freePort()))
            .withEnv("POSTGRES_PORT", String.valueOf(freePort()))
            .withEnv("KAFKA_PORT", String.valueOf(freePort()))
            .withEnv("MONGO_PORT", String.valueOf(freePort()));

    void start() {
        compose.withServices(APPLICATION_SERVICES.toArray(String[]::new));
        APPLICATION_SERVICES.forEach(service -> compose.waitingFor(
                service, Wait.forHealthcheck().withStartupTimeout(Duration.ofMinutes(5))));
        compose.start();
    }

    void stop() {
        compose.stop();
    }

    String accountUrl() {
        return "http://localhost:" + accountPort;
    }

    String transferUrl() {
        return "http://localhost:" + transferPort;
    }

    String paymentUrl() {
        return "http://localhost:" + paymentPort;
    }

    String queryUrl() {
        return "http://localhost:" + queryPort;
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }
}
