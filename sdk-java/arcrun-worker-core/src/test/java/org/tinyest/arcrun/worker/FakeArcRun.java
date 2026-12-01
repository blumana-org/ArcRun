package org.tinyest.arcrun.worker;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/** Records every callback; answers 200 unless a status is scripted for a body fragment. */
final class FakeArcRun implements AutoCloseable {

    record Call(String method, String path, String auth, String body) {
    }

    private final HttpServer server;
    final List<Call> calls = new CopyOnWriteArrayList<>();
    final Map<String, Integer> statusWhenBodyContains = new ConcurrentHashMap<>();

    FakeArcRun() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            calls.add(new Call(ex.getRequestMethod(), ex.getRequestURI().getPath(),
                    ex.getRequestHeaders().getFirst("Authorization"), body));
            int status = statusWhenBodyContains.entrySet().stream().filter(e -> body.contains(e.getKey()))
                    .map(Map.Entry::getValue).findFirst().orElse(200);
            byte[] out = (status == 409 ? "{\"error\":\"conflict\",\"current_status\":\"Canceled\"}" : "{}")
                    .getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(status, out.length);
            ex.getResponseBody().write(out);
            ex.close();
        });
        server.start();
    }

    String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    Call await(Predicate<Call> match) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            for (Call c : calls) {
                if (match.test(c)) {
                    return c;
                }
            }
            Thread.sleep(10);
        }
        throw new AssertionError("no matching call; got " + calls);
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
