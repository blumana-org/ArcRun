package org.tinyest.arcrun.worker;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import org.tinyest.arcrun.client.model.Webhook;

/**
 * Builds the webhooks that point ArcRun at this worker, already carrying the shared-secret header.
 *
 * <pre>{@code
 * NewTask.builder("import", "Import", "import")
 *     .onStart(worker.webhooks().start("import", Map.of("file", "s3://…")))
 *     .onSuccess(worker.webhooks().event("import-done"))
 * }</pre>
 */
public final class ArcRunWebhooks {

    /** Header carrying the worker shared secret on every ArcRun → worker request. */
    public static final String SECRET_HEADER = "X-ArcRun-Worker-Secret";

    private final String root;
    private final String secret;

    ArcRunWebhooks(String publicUrl, String basePath, String secret) {
        this.root = publicUrl == null ? null : publicUrl + basePath;
        this.secret = secret;
    }

    /** Start webhook dispatching to the handler registered for {@code kind}. */
    public Webhook start(String kind) {
        return start(kind, null);
    }

    /** Start webhook with a body handed to the handler as {@link TaskContext#body()}. */
    public Webhook start(String kind, Object body) {
        return signed(Webhook.post(url("start", kind))).withBody(body);
    }

    /** Notification webhook routed to the listener registered under {@code name}. */
    public Webhook event(String name) {
        return event(name, null);
    }

    public Webhook event(String name, Object body) {
        return signed(Webhook.post(url("events", name))).withBody(body);
    }

    String cancelUrl(java.util.UUID taskId) {
        return url("cancel", taskId.toString());
    }

    String secret() {
        return secret;
    }

    private String url(String route, String name) {
        if (root == null) {
            throw new IllegalStateException("the worker public URL is not configured");
        }
        Objects.requireNonNull(name, "name");
        return root + "/" + route + "/" + URLEncoder.encode(name, StandardCharsets.UTF_8).replace("+", "%20");
    }

    Webhook signed(Webhook webhook) {
        return secret == null ? webhook : webhook.withHeader(SECRET_HEADER, secret);
    }
}
