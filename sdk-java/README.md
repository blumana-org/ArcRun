# ArcRun Java SDK

Java 21+ SDK for the [ArcRun](../README.md) API, in three layers:

| Artifact | Purpose | Dependencies |
|----------|---------|--------------|
| `arcrun-client` | Typed HTTP client: tasks, batches, DAGs, webhook deliveries, health | `java.net.http`, Jackson 3 |
| `arcrun-worker-core` | Webhook receiver: start, progress, completion, cancellation, events | `arcrun-client` |
| `arcrun-quarkus` | Quarkus 4 extension: `@ArcRunTask`, CDI beans, routes, health, OpenTelemetry, Dev Services | Quarkus |

The API is synchronous by design. Run it on virtual threads, which is the worker's default executor.

## Installation

The artifacts are published to GitHub Packages. That registry requires authentication, even for reads. Add a server entry with a token that has `read:packages` to `~/.m2/settings.xml`:

```xml
<servers>
  <server>
    <id>github-arcrun</id>
    <username>YOUR_GITHUB_USER</username>
    <password>YOUR_TOKEN</password>
  </server>
</servers>
```

Then add the repository and the dependency to your `pom.xml`:

```xml
<repositories>
  <repository>
    <id>github-arcrun</id>
    <url>https://maven.pkg.github.com/blumana-org/ArcRun</url>
  </repository>
</repositories>

<dependency>
  <groupId>org.tinyest.arcrun</groupId>
  <artifactId>arcrun-quarkus</artifactId> <!-- or arcrun-client / arcrun-worker-core -->
  <version>0.1.0</version>
</dependency>
```

## Client

```java
ArcRunClient client = ArcRunClient.builder()
        .baseUrl("http://arcrun:8085")
        .bearerToken(System.getenv("ARCRUN_TOKEN")) // only when ArcRun sets AUTH_TOKEN
        .build();

CreatedBatch batch = client.tasks().create(BatchRequest.builder()
        .task(NewTask.builder("extract", "extract-2026-12", "extract")
                .onStart(Webhook.post("https://worker.example.com/jobs/extract"))
                .timeoutSeconds(300))
        .task(NewTask.builder("load", "load-2026-12", "load")
                .onStart(Webhook.post("https://worker.example.com/jobs/load"))
                .dependsOn("extract"))
        .build());

TaskDetails details = client.tasks().get(batch.tasks().get(0).id()).orElseThrow();
client.tasks().stream(TaskQuery.all().withKind("extract")).forEach(System.out::println);
```

Errors map to typed exceptions:

| Exception | Meaning |
|-----------|---------|
| `ArcRunBadRequestException` | 400, with validation details |
| `ArcRunUnauthorizedException` | 401 |
| `ArcRunNotFoundException` | 404 |
| `ArcRunConflictException` | 409, with the current task status |
| `ArcRunApiException` | Any other HTTP error |
| `ArcRunTransportException` | Network failure |

Every one of these extends the unchecked `ArcRunException`. A `RequestCustomizer` can add headers to every request; the Quarkus extension uses one to propagate trace context.

## Worker without a framework

`ArcRunWorker` implements the receiver side of the [webhook contract](../docs/webhooks.md). It is independent of any HTTP server: give it a `WorkerRequest` and it returns a `WorkerResponse`. `JdkHttpServerAdapter` mounts it on the JDK's built-in `HttpServer`:

```java
ArcRunWorker worker = ArcRunWorker.builder()
        .client(client)
        .publicUrl("https://worker.example.com")     // how ArcRun reaches this process
        .sharedSecret(System.getenv("WORKER_SECRET"))
        .handler("import", ctx -> {
            ImportRequest req = ctx.bodyAs(ImportRequest.class);
            for (Item item : req.items()) {
                ctx.throwIfCancelled();
                process(item);
                ctx.succeeded(1);                     // buffered, flushed periodically
            }
        })
        .onEvent("audit", event -> log.info("{} {}", event.taskId(), event.status()))
        .build();

HttpServer server = HttpServer.create(new InetSocketAddress(8080), 0);
JdkHttpServerAdapter.mount(server, worker);
server.start();

// Build on_start / on_success actions that point at this worker, including the secret header:
NewTask.builder("a", "import-42", "import")
        .onStart(worker.webhooks().start("import", new ImportRequest(items)))
        .onSuccess(worker.webhooks().event("audit"));
```

Routes, all under `basePath` (default `/arcrun`):

| Route | Role |
|-------|------|
| `POST /start/{kind}` | Start a task |
| `POST /cancel/{taskId}` | Cancel a task |
| `POST /events/{name}` | Notification event (end, cancel or batch_complete) |

What the worker does for you:

- **Start:**
  - accepts the job and replies `202` with a cancel action that points back to this worker;
  - runs the handler on the executor;
  - when ArcRun sends `X-Task-Start-Ack-Required: true`, sends the start ACK (`PATCH {"status":"Running"}`) before running the handler.
- **Completion:**
  - a normal return reports `Success`;
  - an exception reports `Failure`, with the exception message as `failure_reason`;
  - remaining progress counters are sent in the same final PATCH.
- **Progress:** `progress`, `succeeded` and `failed` accumulate locally and are flushed every `progressFlushInterval` (5 s by default). Each flush also resets ArcRun's inactivity timeout.
- **Cancellation:** cooperative. `isCancelled()` and `throwIfCancelled()` let the handler stop. With `interruptOnCancel(true)`, the handler thread is also interrupted. A cancelled task never sends a final report.
- **Idempotency:**
  - a repeated start, identified by its `Idempotency-Key`, runs only once;
  - an event whose listener threw is released, so ArcRun's retry runs it again.

  The default `InMemoryIdempotencyStore` only deduplicates within one process. With several replicas, provide your own `IdempotencyStore`, backed by your database or Redis.
- **Retries:** calls to ArcRun are retried three times with exponential backoff on network errors, 5xx and 429. A `409` on the final report means the task was already terminal, for example after a cancellation or a timeout, so it is dropped.
- **Security:**
  - Every route requires the `X-ArcRun-Worker-Secret` header when a shared secret is configured; the comparison is constant-time.
  - Callbacks always go to the client's configured ArcRun URL. The host in the `handle` parameter is never trusted.

## Quarkus extension

Add `arcrun-quarkus`, then annotate methods on any class. The class becomes a `@Singleton` bean unless it already declares a scope:

```java
public class ImportJobs {

    @Inject
    Repository repository;

    @ArcRunTask("import")
    void importItems(TaskContext ctx, ImportRequest request) {   // (TaskContext), (TaskContext, T) or (T)
        for (var item : request.items()) {
            ctx.throwIfCancelled();
            repository.save(item);
            ctx.succeeded(1);
        }
    }

    @OnArcRunEvent("audit")
    void audit(ArcRunEvent event) {
        if (event.isBatchComplete()) { /* ... */ }
    }
}
```

`ArcRunClient`, `ArcRunWorker` and `ArcRunWebhooks` are available for injection:

```java
@Inject ArcRunClient client;
@Inject ArcRunWebhooks webhooks;

client.tasks().create(BatchRequest.of(
        NewTask.builder("a", "import-42", "import")
                .onStart(webhooks.start("import", new ImportRequest(items)))
                .build()));
```

The build fails when a handler is invalid: a wrong signature, a static or private method, or a duplicate kind or event name.

### Configuration

| Property | Default | Description |
|----------|---------|-------------|
| `arcrun.url` | Dev Services in dev and test mode | ArcRun base URL |
| `arcrun.token` | none | Bearer token, if ArcRun sets `AUTH_TOKEN` |
| `arcrun.request-timeout` / `arcrun.connect-timeout` | `30s` / `5s` | Client timeouts |
| `arcrun.worker.enabled` | `true` | Mount the receiver routes |
| `arcrun.worker.public-url` | Dev Services: `http://host.testcontainers.internal:<port>` | URL that ArcRun uses to call this application |
| `arcrun.worker.base-path` | `/arcrun` | Route prefix |
| `arcrun.worker.shared-secret` | none | Value for `X-ArcRun-Worker-Secret` (strongly recommended) |
| `arcrun.worker.progress-flush-interval` | `5s` | Progress flush period |
| `arcrun.worker.interrupt-on-cancel` | `false` | Interrupt the handler thread on cancel |
| `arcrun.worker.shutdown-grace` | `30s` | How long running tasks get at shutdown |
| `arcrun.worker.max-body-size` | `1048576` | Request body limit, in bytes |
| `arcrun.health.enabled` | `true` | Readiness check (requires `quarkus-smallrye-health`) |
| `arcrun.devservices.enabled` | `true` | Dev Services |
| `arcrun.devservices.image-name` | `plawn/arcrun:master` | ArcRun image |
| `arcrun.devservices.postgres-image-name` | `postgres:18-alpine` | PostgreSQL image |

### Integrations

- **Health:** with `quarkus-smallrye-health`, a readiness check named `ArcRun` calls `GET /ready`.
- **OpenTelemetry:** with `quarkus-opentelemetry`, outgoing client calls carry the current trace context.
- **Dev Services:** in dev and test mode, when `arcrun.url` is not set and Docker is available, the extension starts PostgreSQL and ArcRun.
  - ArcRun reaches the application through Testcontainers port forwarding (`host.testcontainers.internal`), so the application can keep listening on localhost. This requires a fixed HTTP port, not `0`.
  - The extension sets `arcrun.url` and `arcrun.worker.public-url` automatically.
  - A `@QuarkusTest` can therefore create tasks and watch them run without any setup. See `arcrun-quarkus/integration-tests`.

## Building

```sh
cd sdk-java
mvn verify          # unit tests + Quarkus end-to-end tests (needs Docker)
```

Releases are published by `.github/workflows/java-sdk.yaml` when a `java-sdk-v<version>` tag is pushed, for example `java-sdk-v0.1.0`.
