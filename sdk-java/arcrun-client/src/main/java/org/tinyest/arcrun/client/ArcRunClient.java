package org.tinyest.arcrun.client;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.tinyest.arcrun.client.model.Health;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Thread-safe client for the ArcRun HTTP API. Create one per ArcRun server and share it.
 *
 * <pre>{@code
 * ArcRunClient client = ArcRunClient.builder()
 *     .baseUrl("https://arcrun.internal")
 *     .bearerToken(System.getenv("ARCRUN_TOKEN"))
 *     .build();
 * CreatedBatch batch = client.tasks().create(BatchRequest.of(
 *     NewTask.builder("import", "Import records", "import")
 *         .onStart(Webhook.post("https://worker.internal/arcrun/start/import"))
 *         .build()));
 * }</pre>
 */
public final class ArcRunClient {

    public static final String VERSION = "0.1.0";

    private final Transport transport;
    private final TasksApi tasks;
    private final BatchesApi batches;
    private final DeliveriesApi deliveries;

    private ArcRunClient(Transport transport) {
        this.transport = transport;
        this.tasks = new TasksApi(transport);
        this.batches = new BatchesApi(transport);
        this.deliveries = new DeliveriesApi(transport);
    }

    public static Builder builder() {
        return new Builder();
    }

    /** JSON mapper configured for the ArcRun wire format, suitable for parsing webhook payloads. */
    public static JsonMapper defaultJsonMapper() {
        return JsonMapper.builder()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .disable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .build();
    }

    public TasksApi tasks() {
        return tasks;
    }

    public BatchesApi batches() {
        return batches;
    }

    public DeliveriesApi deliveries() {
        return deliveries;
    }

    /** Liveness and pool status. Always HTTP 200; check {@link Health#isOk()}. */
    public Health health() {
        return transport.read(transport.exchange("GET", "/health", null, null, 200), Health.class);
    }

    /** True when ArcRun can serve traffic (HTTP 200 on {@code /ready}), false on 503. */
    public boolean isReady() {
        HttpResponse<byte[]> response = transport.exchange("GET", "/ready", null, null, 200, 503);
        return response.statusCode() == 200;
    }

    public URI baseUrl() {
        return transport.baseUrl();
    }

    public JsonMapper jsonMapper() {
        return transport.json();
    }

    /**
     * Callback URL ArcRun passes as {@code ?handle=} for this task. Workers do not need it: the SDK
     * always reports to the configured base URL.
     */
    public URI taskUrl(UUID taskId) {
        return URI.create(transport.baseUrl() + "/task/" + taskId);
    }

    public static final class Builder {
        private URI baseUrl;
        private String bearerToken;
        private HttpClient httpClient;
        private JsonMapper jsonMapper;
        private Duration connectTimeout = Duration.ofSeconds(5);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private final List<RequestCustomizer> customizers = new ArrayList<>();
        private String userAgent = "arcrun-java/" + VERSION;

        private Builder() {
        }

        /** Server root, e.g. {@code https://arcrun.internal}. A trailing slash is ignored. */
        public Builder baseUrl(String url) {
            return baseUrl(URI.create(url));
        }

        public Builder baseUrl(URI url) {
            String s = url.toString();
            while (s.endsWith("/")) {
                s = s.substring(0, s.length() - 1);
            }
            URI normalized = URI.create(s);
            if (!"http".equals(normalized.getScheme()) && !"https".equals(normalized.getScheme())) {
                throw new IllegalArgumentException("baseUrl must be http(s): " + url);
            }
            this.baseUrl = normalized;
            return this;
        }

        /** Token matching the server's {@code AUTH_TOKEN}. Null or blank sends no Authorization header. */
        public Builder bearerToken(String token) {
            this.bearerToken = token;
            return this;
        }

        /** Custom JDK client (TLS, proxy, executor). {@link #connectTimeout} is then ignored. */
        public Builder httpClient(HttpClient client) {
            this.httpClient = client;
            return this;
        }

        /** Replaces the JSON mapper. It must keep record and {@code @JsonProperty} support. */
        public Builder jsonMapper(JsonMapper mapper) {
            this.jsonMapper = mapper;
            return this;
        }

        public Builder connectTimeout(Duration timeout) {
            this.connectTimeout = Objects.requireNonNull(timeout);
            return this;
        }

        /** Per-request timeout (default 30s). */
        public Builder requestTimeout(Duration timeout) {
            this.requestTimeout = Objects.requireNonNull(timeout);
            return this;
        }

        public Builder requestCustomizer(RequestCustomizer customizer) {
            this.customizers.add(Objects.requireNonNull(customizer));
            return this;
        }

        public Builder userAgent(String agent) {
            this.userAgent = Objects.requireNonNull(agent);
            return this;
        }

        public ArcRunClient build() {
            if (baseUrl == null) {
                throw new IllegalStateException("baseUrl is required");
            }
            HttpClient http = httpClient != null ? httpClient : HttpClient.newBuilder()
                    .connectTimeout(connectTimeout)
                    // ArcRun never redirects; following one could leak the bearer token.
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build();
            JsonMapper mapper = jsonMapper != null ? jsonMapper : defaultJsonMapper();
            return new ArcRunClient(new Transport(baseUrl, http, mapper, bearerToken, requestTimeout, customizers,
                    userAgent));
        }
    }
}
