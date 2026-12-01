package org.tinyest.arcrun.client;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.tinyest.arcrun.client.model.TaskStatus;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** HTTP plumbing shared by the API facades. */
final class Transport {

    private final URI baseUrl;
    private final HttpClient http;
    private final JsonMapper json;
    private final String authorization;
    private final Duration requestTimeout;
    private final List<RequestCustomizer> customizers;
    private final String userAgent;

    Transport(URI baseUrl, HttpClient http, JsonMapper json, String bearerToken, Duration requestTimeout,
              List<RequestCustomizer> customizers, String userAgent) {
        this.baseUrl = baseUrl;
        this.http = http;
        this.json = json;
        this.authorization = bearerToken == null || bearerToken.isBlank() ? null : "Bearer " + bearerToken;
        this.requestTimeout = requestTimeout;
        this.customizers = List.copyOf(customizers);
        this.userAgent = userAgent;
    }

    URI baseUrl() {
        return baseUrl;
    }

    JsonMapper json() {
        return json;
    }

    HttpResponse<byte[]> send(String method, String path, Map<String, String> query, Object body) {
        URI uri = URI.create(baseUrl + path + queryString(query));
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .timeout(requestTimeout)
                .header("Accept", "application/json")
                .header("User-Agent", userAgent);
        if (authorization != null) {
            request.header("Authorization", authorization);
        }
        if (body != null) {
            byte[] payload;
            try {
                payload = json.writeValueAsBytes(body);
            } catch (JacksonException e) {
                throw new ArcRunException("cannot serialize request body for " + method + " " + path, e);
            }
            request.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofByteArray(payload));
        } else {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        }
        for (RequestCustomizer customizer : customizers) {
            customizer.customize(request);
        }
        try {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (IOException e) {
            throw new ArcRunTransportException(method + " " + uri + " failed: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ArcRunTransportException(method + " " + uri + " interrupted", e);
        }
    }

    /** Sends and throws the mapped exception unless the status is one of {@code expected}. */
    HttpResponse<byte[]> exchange(String method, String path, Map<String, String> query, Object body, int... expected) {
        HttpResponse<byte[]> response = send(method, path, query, body);
        for (int status : expected) {
            if (response.statusCode() == status) {
                return response;
            }
        }
        throw toException(response);
    }

    <T> T read(HttpResponse<byte[]> response, Class<T> type) {
        try {
            return json.readValue(response.body(), type);
        } catch (JacksonException e) {
            throw new ArcRunException("cannot parse ArcRun response as " + type.getSimpleName(), e);
        }
    }

    <T> T read(HttpResponse<byte[]> response, TypeReference<T> type) {
        try {
            return json.readValue(response.body(), type);
        } catch (JacksonException e) {
            throw new ArcRunException("cannot parse ArcRun response as " + type.getType(), e);
        }
    }

    ArcRunApiException toException(HttpResponse<byte[]> response) {
        String raw = new String(response.body(), StandardCharsets.UTF_8);
        JsonNode node = tryParse(response.body());
        String message = node != null && node.hasNonNull("error") ? node.get("error").asString() : raw.strip();
        if (message.isEmpty()) {
            message = "no response body";
        }
        return switch (response.statusCode()) {
            case 400 -> new ArcRunBadRequestException(message, details(node), batchId(node), raw);
            case 401 -> new ArcRunUnauthorizedException(raw);
            case 404 -> new ArcRunNotFoundException(message, raw);
            case 409 -> new ArcRunConflictException(message, currentStatus(node), raw);
            default -> new ArcRunApiException(response.statusCode(), message, raw);
        };
    }

    private JsonNode tryParse(byte[] body) {
        if (body.length == 0) {
            return null;
        }
        try {
            JsonNode node = json.readTree(body);
            return node != null && node.isObject() ? node : null;
        } catch (JacksonException e) {
            return null;
        }
    }

    private static List<String> details(JsonNode node) {
        List<String> details = new ArrayList<>();
        if (node != null && node.has("details") && node.get("details").isArray()) {
            node.get("details").forEach(d -> details.add(d.asString()));
        }
        return details;
    }

    private static UUID batchId(JsonNode node) {
        if (node == null || !node.hasNonNull("batch_id")) {
            return null;
        }
        try {
            return UUID.fromString(node.get("batch_id").asString());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private TaskStatus currentStatus(JsonNode node) {
        if (node == null || !node.hasNonNull("current_status")) {
            return null;
        }
        try {
            return json.treeToValue(node.get("current_status"), TaskStatus.class);
        } catch (JacksonException e) {
            return null;
        }
    }

    private static String queryString(Map<String, String> query) {
        if (query == null || query.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> entry : query.entrySet()) {
            if (entry.getValue() == null) {
                continue;
            }
            sb.append(sb.isEmpty() ? '?' : '&')
                    .append(URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8))
                    .append('=')
                    .append(URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8));
        }
        return sb.toString();
    }
}
