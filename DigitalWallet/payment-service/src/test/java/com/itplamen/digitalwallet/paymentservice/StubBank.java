package com.itplamen.digitalwallet.paymentservice;

import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

public class StubBank implements AutoCloseable {

    public record Call(String method, String path, String idempotencyKey, String body) { }

    private final List<Call> calls = new CopyOnWriteArrayList<>();
    private final DisposableServer server;
    private volatile Function<Call, Mono<Void>> beforeResponding = call -> Mono.empty();

    public StubBank() {
        server = HttpServer.create()
                .port(0)
                .handle((request, response) -> request.receive()
                        .aggregate()
                        .asString()
                        .defaultIfEmpty("")
                        .map(body -> new Call(
                                request.method().name(),
                                request.uri(),
                                request.requestHeaders().get("Idempotency-Key"),
                                body))
                        .flatMap(call -> beforeResponding.apply(call).then(Mono.fromRunnable(() -> calls.add(call))))
                        .then(Mono.defer(() -> response.status(202)
                                .header("Content-Type", "application/json")
                                .sendString(Mono.just("{\"payoutId\":\"" + UUID.randomUUID() + "\"}"))
                                .then())))
                .bindNow();
    }

    public String url() {
        return "http://localhost:" + server.port();
    }

    public List<Call> calls() {
        return calls;
    }

    public void beforeResponding(Function<Call, Mono<Void>> action) {
        beforeResponding = action;
    }

    @Override
    public void close() {
        server.disposeNow();
    }
}
