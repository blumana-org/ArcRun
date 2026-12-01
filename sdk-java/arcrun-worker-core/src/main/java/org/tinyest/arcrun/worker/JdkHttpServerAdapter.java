package org.tinyest.arcrun.worker;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;

/** Mounts an {@link ArcRunWorker} on a JDK {@link HttpServer}, for plain-Java services and tests. */
public final class JdkHttpServerAdapter {

    private JdkHttpServerAdapter() {
    }

    public static void mount(HttpServer server, ArcRunWorker worker) {
        server.createContext(worker.basePath() + "/", exchange -> serve(worker, exchange));
    }

    private static void serve(ArcRunWorker worker, HttpExchange exchange) throws IOException {
        try (exchange) {
            byte[] body = exchange.getRequestBody().readAllBytes();
            WorkerResponse response = worker.handle(new WorkerRequest(exchange.getRequestMethod(),
                    exchange.getRequestURI().getRawPath(), exchange.getRequestURI().getRawQuery(),
                    exchange.getRequestHeaders(), body));
            if (response.hasBody()) {
                exchange.getResponseHeaders().set("Content-Type", response.contentType());
                exchange.sendResponseHeaders(response.status(), response.body().length);
                exchange.getResponseBody().write(response.body());
            } else {
                exchange.sendResponseHeaders(response.status(), -1);
            }
        }
    }
}
