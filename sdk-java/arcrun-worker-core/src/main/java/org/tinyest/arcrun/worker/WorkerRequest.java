package org.tinyest.arcrun.worker;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Framework-neutral view of an incoming webhook request. Adapters (JDK HttpServer, Vert.x, Servlet…) build one
 * and pass it to {@link ArcRunWorker#handle(WorkerRequest)}.
 *
 * @param method HTTP method
 * @param path   request path, including the worker base path
 * @param query  raw (still URL-encoded) query string, or {@code null}
 * @param headers request headers; names are matched case-insensitively
 * @param body   raw body, possibly empty
 */
public record WorkerRequest(String method, String path, String query, Map<String, List<String>> headers, byte[] body) {

    public WorkerRequest {
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(path, "path");
        Map<String, List<String>> normalized = new HashMap<>();
        if (headers != null) {
            headers.forEach((k, v) -> {
                if (k != null && v != null) {
                    normalized.merge(k.toLowerCase(Locale.ROOT), List.copyOf(v), (a, b) -> {
                        var all = new java.util.ArrayList<>(a);
                        all.addAll(b);
                        return List.copyOf(all);
                    });
                }
            });
        }
        headers = Map.copyOf(normalized);
        body = body == null ? new byte[0] : body;
    }

    /** First value of a header, or {@code null}. */
    public String header(String name) {
        List<String> values = headers.get(name.toLowerCase(Locale.ROOT));
        return values == null || values.isEmpty() ? null : values.get(0);
    }

    /** First value of a decoded query parameter, or {@code null}. */
    public String queryParam(String name) {
        if (query == null || query.isEmpty()) {
            return null;
        }
        for (String pair : query.split("&")) {
            int eq = pair.indexOf('=');
            String key = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq), StandardCharsets.UTF_8);
            if (key.equals(name)) {
                return eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            }
        }
        return null;
    }
}
