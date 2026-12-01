package org.tinyest.arcrun.worker;

import java.lang.System.Logger.Level;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.tinyest.arcrun.client.ArcRunApiException;
import org.tinyest.arcrun.client.ArcRunClient;
import org.tinyest.arcrun.client.ArcRunConflictException;
import org.tinyest.arcrun.client.ArcRunException;
import org.tinyest.arcrun.client.ArcRunNotFoundException;
import org.tinyest.arcrun.client.model.ActionKind;
import org.tinyest.arcrun.client.model.TaskStatus;
import org.tinyest.arcrun.client.model.TaskUpdate;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.MissingNode;

/**
 * Receives ArcRun webhooks and runs task handlers. Framework-neutral: an adapter turns HTTP requests into
 * {@link WorkerRequest}s (see {@link JdkHttpServerAdapter}, or the Quarkus extension).
 *
 * <p>Routes, relative to {@code basePath}:
 * <ul>
 *   <li>{@code POST /start/{kind}} — accepts the task (202), runs the handler on the executor, sends the start
 *       ACK first when requested, then reports Success/Failure with the remaining progress counters;</li>
 *   <li>{@code POST /cancel/{taskId}} — cancel action registered in the start response;</li>
 *   <li>{@code * /events/{name}} — end/cancel/batch-complete notifications, deduplicated by {@code Idempotency-Key}.</li>
 * </ul>
 *
 * <p>Callbacks always go to the client's configured base URL: the {@code handle} query parameter is only used to
 * read the task id, so the bearer token is never sent to a host chosen by the request.
 */
public final class ArcRunWorker implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(ArcRunWorker.class.getName());
    private static final int MAX_FAILURE_REASON = 4000;
    private static final int REPORT_ATTEMPTS = 3;

    private final ArcRunClient client;
    private final String basePath;
    private final ArcRunWebhooks webhooks;
    private final byte[] secret;
    private final Map<String, TaskHandler> handlers;
    private final Map<String, EventListener> listeners;
    private final ExecutorService executor;
    private final boolean ownsExecutor;
    private final IdempotencyStore idempotency;
    private final boolean interruptOnCancel;
    private final Duration retryBackoff;
    private final ScheduledExecutorService flusher;
    private final Map<UUID, TaskContext> running = new ConcurrentHashMap<>();

    private ArcRunWorker(Builder b) {
        this.client = Objects.requireNonNull(b.client, "client");
        this.basePath = b.basePath;
        this.webhooks = new ArcRunWebhooks(b.publicUrl, b.basePath, b.sharedSecret);
        this.secret = b.sharedSecret == null ? null : b.sharedSecret.getBytes(StandardCharsets.UTF_8);
        this.handlers = Map.copyOf(b.handlers);
        this.listeners = Map.copyOf(b.listeners);
        this.ownsExecutor = b.executor == null;
        this.executor = b.executor != null ? b.executor : Executors.newVirtualThreadPerTaskExecutor();
        this.idempotency = b.idempotencyStore != null ? b.idempotencyStore : new InMemoryIdempotencyStore();
        this.interruptOnCancel = b.interruptOnCancel;
        this.retryBackoff = b.retryBackoff;
        this.flusher = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon()
                .name("arcrun-progress-flusher").factory());
        long period = b.progressFlushInterval.toMillis();
        flusher.scheduleWithFixedDelay(this::flushAll, period, period, TimeUnit.MILLISECONDS);
    }

    public static Builder builder() {
        return new Builder();
    }

    public ArcRunWebhooks webhooks() {
        return webhooks;
    }

    public String basePath() {
        return basePath;
    }

    public Set<String> kinds() {
        return handlers.keySet();
    }

    public Set<String> eventNames() {
        return listeners.keySet();
    }

    /** Number of tasks currently executing in this process. */
    public int runningTasks() {
        return running.size();
    }

    public ArcRunClient client() {
        return client;
    }

    /** Dispatches one webhook request. Never throws: errors become HTTP statuses. */
    public WorkerResponse handle(WorkerRequest request) {
        String path = request.path();
        if (!path.startsWith(basePath + "/")) {
            return WorkerResponse.of(404);
        }
        String[] parts = path.substring(basePath.length() + 1).split("/", -1);
        if (parts.length != 2 || parts[1].isEmpty()) {
            return WorkerResponse.of(404);
        }
        if (!authorized(request)) {
            return WorkerResponse.json(401, "{\"error\":\"invalid worker secret\"}");
        }
        String name = URLDecoder.decode(parts[1], StandardCharsets.UTF_8);
        try {
            return switch (parts[0]) {
                case "start" -> start(name, request);
                case "cancel" -> cancel(name);
                case "events" -> event(name, request);
                default -> WorkerResponse.of(404);
            };
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "ArcRun webhook " + path + " failed", e);
            return WorkerResponse.json(500, "{\"error\":\"internal error\"}");
        }
    }

    private boolean authorized(WorkerRequest request) {
        if (secret == null) {
            return true;
        }
        String provided = request.header(ArcRunWebhooks.SECRET_HEADER);
        return provided != null && MessageDigest.isEqual(secret, provided.getBytes(StandardCharsets.UTF_8));
    }

    // ---------------------------------------------------------------- start

    private WorkerResponse start(String kind, WorkerRequest request) {
        if (!"POST".equalsIgnoreCase(request.method())) {
            return WorkerResponse.of(405);
        }
        TaskHandler handler = handlers.get(kind);
        if (handler == null) {
            return WorkerResponse.json(404, "{\"error\":\"no handler for kind\"}");
        }
        UUID taskId = taskId(request);
        if (taskId == null) {
            return WorkerResponse.json(400, "{\"error\":\"missing task id (X-Task-Id or handle)\"}");
        }
        JsonNode body;
        try {
            body = parse(request.body());
        } catch (JacksonException e) {
            return WorkerResponse.json(400, "{\"error\":\"invalid JSON body\"}");
        }
        String key = request.header("Idempotency-Key");
        if (key == null) {
            key = taskId + ":start";
        }
        if (!idempotency.markIfAbsent(key)) {
            LOG.log(Level.DEBUG, "duplicate start for task {0}, ignored", taskId);
            return accepted(taskId);
        }
        boolean ackRequired = "true".equalsIgnoreCase(request.header("X-Task-Start-Ack-Required"));
        Map<String, String> headers = new LinkedHashMap<>();
        request.headers().forEach((k, v) -> headers.put(k, v.get(0)));
        TaskContext ctx = new TaskContext(taskId, kind, body, ackRequired, key, headers, client);
        running.put(taskId, ctx);
        try {
            ctx.future(executor.submit(() -> execute(ctx, handler)));
        } catch (RejectedExecutionException e) {
            running.remove(taskId, ctx);
            idempotency.release(key);
            return WorkerResponse.json(503, "{\"error\":\"worker saturated\"}");
        }
        return accepted(taskId);
    }

    private UUID taskId(WorkerRequest request) {
        String raw = request.header("X-Task-Id");
        if (raw == null) {
            String handle = request.queryParam("handle");
            if (handle != null) {
                String p = URI.create(handle).getPath();
                raw = p == null ? null : p.substring(p.lastIndexOf('/') + 1);
            }
        }
        try {
            return raw == null ? null : UUID.fromString(raw.trim());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private WorkerResponse accepted(UUID taskId) {
        try {
            var cancel = webhooks.signed(org.tinyest.arcrun.client.model.Webhook.post(webhooks.cancelUrl(taskId)));
            Map<String, Object> action = new LinkedHashMap<>();
            action.put("kind", ActionKind.WEBHOOK);
            action.put("params", cancel);
            return WorkerResponse.json(202, client.jsonMapper().writeValueAsString(action));
        } catch (IllegalStateException noPublicUrl) {
            return WorkerResponse.of(202);
        }
    }

    private void execute(TaskContext ctx, TaskHandler handler) {
        try {
            if (ctx.isCancelled()) {
                return;
            }
            if (ctx.startAckRequired() && !sendStartAck(ctx)) {
                return;
            }
            TaskUpdate outcome;
            try {
                handler.handle(ctx);
                outcome = TaskUpdate.succeeded();
            } catch (TaskCancelledException e) {
                return;
            } catch (InterruptedException e) {
                if (ctx.isCancelled()) {
                    return;
                }
                Thread.currentThread().interrupt();
                outcome = TaskUpdate.failed("interrupted");
            } catch (Throwable e) {
                if (ctx.isCancelled()) {
                    return;
                }
                LOG.log(Level.WARNING, "handler for task " + ctx.taskId() + " (" + ctx.kind() + ") failed", e);
                outcome = TaskUpdate.failed(reason(e));
            }
            if (ctx.isCancelled()) {
                return;
            }
            report(ctx, ctx.reporter().finish(outcome));
        } finally {
            running.remove(ctx.taskId(), ctx);
        }
    }

    private boolean sendStartAck(TaskContext ctx) {
        for (int attempt = 1; ; attempt++) {
            try {
                client.tasks().ackStart(ctx.taskId());
                return true;
            } catch (ArcRunConflictException | ArcRunNotFoundException e) {
                LOG.log(Level.INFO, "task {0} no longer accepts a start ACK ({1}); skipping", ctx.taskId(),
                        e.getMessage());
                return false;
            } catch (ArcRunException e) {
                if (attempt >= REPORT_ATTEMPTS || !retryable(e) || !sleep(attempt)) {
                    LOG.log(Level.ERROR, "start ACK for task " + ctx.taskId() + " failed", e);
                    return false;
                }
            }
        }
    }

    private void report(TaskContext ctx, TaskUpdate update) {
        for (int attempt = 1; ; attempt++) {
            try {
                client.tasks().update(ctx.taskId(), update);
                return;
            } catch (ArcRunConflictException e) {
                LOG.log(Level.INFO, "task {0} already terminal ({1}); final report dropped", ctx.taskId(),
                        e.currentStatus().map(TaskStatus::wireName).orElse("?"));
                return;
            } catch (ArcRunException e) {
                if (attempt >= REPORT_ATTEMPTS || !retryable(e) || !sleep(attempt)) {
                    LOG.log(Level.ERROR, "final report for task " + ctx.taskId() + " failed", e);
                    return;
                }
            }
        }
    }

    private static boolean retryable(ArcRunException e) {
        return !(e instanceof ArcRunApiException api) || api.statusCode() >= 500 || api.statusCode() == 429;
    }

    private boolean sleep(int attempt) {
        try {
            Thread.sleep(retryBackoff.multipliedBy(1L << (attempt - 1)));
            return true;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static String reason(Throwable e) {
        String msg = e.getMessage();
        String reason = msg == null || msg.isBlank() ? e.getClass().getName() : msg;
        return reason.length() > MAX_FAILURE_REASON ? reason.substring(0, MAX_FAILURE_REASON) : reason;
    }

    private void flushAll() {
        for (TaskContext ctx : running.values()) {
            try {
                if (ctx.reporter().dirty()) {
                    ctx.reporter().flush();
                }
            } catch (RuntimeException e) {
                LOG.log(Level.DEBUG, "progress flush for task {0} failed, will retry: {1}", ctx.taskId(),
                        e.getMessage());
            }
        }
    }

    // ---------------------------------------------------------------- cancel

    private WorkerResponse cancel(String rawId) {
        UUID taskId;
        try {
            taskId = UUID.fromString(rawId);
        } catch (IllegalArgumentException e) {
            return WorkerResponse.of(404);
        }
        TaskContext ctx = running.get(taskId);
        if (ctx != null) {
            ctx.cancel();
            var future = ctx.future();
            if (interruptOnCancel && future != null) {
                future.cancel(true);
            }
        }
        return WorkerResponse.of(200);
    }

    // ---------------------------------------------------------------- events

    private WorkerResponse event(String name, WorkerRequest request) {
        EventListener listener = listeners.get(name);
        if (listener == null) {
            return WorkerResponse.json(404, "{\"error\":\"no listener for event\"}");
        }
        ArcRunEvent event;
        try {
            event = toEvent(name, request);
        } catch (JacksonException | IllegalArgumentException e) {
            return WorkerResponse.json(400, "{\"error\":\"invalid event payload\"}");
        }
        String key = event.idempotencyKey();
        if (key != null && !idempotency.markIfAbsent("event:" + name + ":" + key)) {
            return WorkerResponse.of(200);
        }
        try {
            listener.onEvent(event);
            return WorkerResponse.of(200);
        } catch (Exception e) {
            if (key != null) {
                idempotency.release("event:" + name + ":" + key);
            }
            LOG.log(Level.WARNING, "listener " + name + " failed; ArcRun will retry", e);
            return WorkerResponse.json(500, "{\"error\":\"listener failed\"}");
        }
    }

    private ArcRunEvent toEvent(String name, WorkerRequest request) {
        JsonNode body = parse(request.body());
        JsonNode arc = body.path("arcrun");
        var mapper = client.jsonMapper();
        String trigger = request.header("X-Task-Trigger");
        if (trigger == null && arc.hasNonNull("trigger")) {
            trigger = arc.get("trigger").asString();
        }
        String taskHeader = request.header("X-Task-Id");
        UUID taskId = taskHeader == null ? null : UUID.fromString(taskHeader.trim());
        TaskStatus status = arc.hasNonNull("status") ? mapper.treeToValue(arc.get("status"), TaskStatus.class) : null;
        Instant endedAt = arc.hasNonNull("ended_at") ? Instant.parse(arc.get("ended_at").asString()) : null;
        UUID batchId = arc.hasNonNull("batch_id") ? UUID.fromString(arc.get("batch_id").asString()) : null;
        Map<String, Long> counts = arc.hasNonNull("counts")
                ? mapper.convertValue(arc.get("counts"), new TypeReference<Map<String, Long>>() { })
                : Map.of();
        Instant completedAt = arc.hasNonNull("completed_at") ? Instant.parse(arc.get("completed_at").asString())
                : null;
        return new ArcRunEvent(name, trigger, request.header("Idempotency-Key"), taskId, status, endedAt, batchId,
                counts, completedAt, body, mapper);
    }

    private JsonNode parse(byte[] raw) {
        if (raw.length == 0) {
            return MissingNode.getInstance();
        }
        return client.jsonMapper().readTree(raw);
    }

    // ---------------------------------------------------------------- lifecycle

    /** Flushes pending progress, stops the flusher and (if owned) the executor, waiting up to {@code grace}. */
    public void close(Duration grace) {
        flushAll();
        flusher.shutdownNow();
        if (ownsExecutor) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(grace.toMillis(), TimeUnit.MILLISECONDS)) {
                    LOG.log(Level.WARNING, "{0} ArcRun task(s) still running at shutdown; ArcRun will time them out",
                            running.size());
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
        }
    }

    @Override
    public void close() {
        close(Duration.ofSeconds(30));
    }

    public static final class Builder {

        private ArcRunClient client;
        private String publicUrl;
        private String basePath = "/arcrun";
        private String sharedSecret;
        private final Map<String, TaskHandler> handlers = new LinkedHashMap<>();
        private final Map<String, EventListener> listeners = new LinkedHashMap<>();
        private ExecutorService executor;
        private IdempotencyStore idempotencyStore;
        private Duration progressFlushInterval = Duration.ofSeconds(5);
        private boolean interruptOnCancel;
        private Duration retryBackoff = Duration.ofMillis(500);

        private Builder() {
        }

        public Builder client(ArcRunClient client) {
            this.client = client;
            return this;
        }

        /** Externally reachable URL of this service, as ArcRun must call it (e.g. {@code http://worker:8080}). */
        public Builder publicUrl(String url) {
            if (url != null) {
                URI uri = URI.create(url);
                if (!"http".equals(uri.getScheme()) && !"https".equals(uri.getScheme())) {
                    throw new IllegalArgumentException("public URL must be http(s): " + url);
                }
                url = url.replaceAll("/+$", "");
            }
            this.publicUrl = url;
            return this;
        }

        public Builder basePath(String path) {
            String p = Objects.requireNonNull(path, "basePath").replaceAll("/+$", "");
            this.basePath = p.startsWith("/") ? p : "/" + p;
            return this;
        }

        /** Secret ArcRun must echo in {@value ArcRunWebhooks#SECRET_HEADER}; added to generated webhooks. */
        public Builder sharedSecret(String secret) {
            this.sharedSecret = secret == null || secret.isEmpty() ? null : secret;
            return this;
        }

        public Builder handler(String kind, TaskHandler handler) {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(handler, "handler");
            if (handlers.putIfAbsent(kind, handler) != null) {
                throw new IllegalArgumentException("duplicate handler for kind " + kind);
            }
            return this;
        }

        public Builder onEvent(String name, EventListener listener) {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(listener, "listener");
            if (listeners.putIfAbsent(name, listener) != null) {
                throw new IllegalArgumentException("duplicate listener for event " + name);
            }
            return this;
        }

        /** Executor running handlers; defaults to one virtual thread per task (owned and shut down by the worker). */
        public Builder executor(ExecutorService executor) {
            this.executor = executor;
            return this;
        }

        public Builder idempotencyStore(IdempotencyStore store) {
            this.idempotencyStore = store;
            return this;
        }

        public Builder progressFlushInterval(Duration interval) {
            if (interval.isNegative() || interval.isZero()) {
                throw new IllegalArgumentException("flush interval must be positive");
            }
            this.progressFlushInterval = interval;
            return this;
        }

        /** Also interrupt the handler thread on cancel (default: cooperative flag only). */
        public Builder interruptOnCancel(boolean interrupt) {
            this.interruptOnCancel = interrupt;
            return this;
        }

        /** Base delay between retries of the start ACK and the final report (doubled each attempt). */
        public Builder retryBackoff(Duration backoff) {
            this.retryBackoff = Objects.requireNonNull(backoff);
            return this;
        }

        public ArcRunWorker build() {
            return new ArcRunWorker(this);
        }
    }
}
