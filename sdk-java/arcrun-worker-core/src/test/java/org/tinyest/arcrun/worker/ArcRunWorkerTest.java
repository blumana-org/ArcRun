package org.tinyest.arcrun.worker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.tinyest.arcrun.client.ArcRunClient;
import org.tinyest.arcrun.client.model.TaskStatus;
import tools.jackson.databind.JsonNode;

class ArcRunWorkerTest {

    record ImportJob(String file) {
    }

    private FakeArcRun arcrun;
    private ArcRunClient client;
    private ArcRunWorker worker;

    @BeforeEach
    void setUp() throws Exception {
        arcrun = new FakeArcRun();
        client = ArcRunClient.builder().baseUrl(arcrun.url()).bearerToken("tok").build();
    }

    @AfterEach
    void tearDown() {
        if (worker != null) {
            worker.close(Duration.ofSeconds(2));
        }
        arcrun.close();
    }

    private ArcRunWorker.Builder builder() {
        return ArcRunWorker.builder().client(client).publicUrl("http://worker:8080/").sharedSecret("shh")
                .retryBackoff(Duration.ofMillis(10));
    }

    private static WorkerRequest start(String kind, UUID id, String body, Map<String, String> extra) {
        Map<String, List<String>> headers = new HashMap<>();
        headers.put("X-ArcRun-Worker-Secret", List.of("shh"));
        headers.put("X-Task-Id", List.of(id.toString()));
        headers.put("Idempotency-Key", List.of(id + ":start"));
        extra.forEach((k, v) -> headers.put(k, List.of(v)));
        return new WorkerRequest("POST", "/arcrun/start/" + kind, "handle=http%3A%2F%2Farcrun%2Ftask%2F" + id,
                headers, body.getBytes(StandardCharsets.UTF_8));
    }

    private JsonNode json(byte[] body) {
        return client.jsonMapper().readTree(body);
    }

    @Test
    void runsHandlerAcksFirstAndReportsSuccessWithCounters() throws Exception {
        AtomicReference<ImportJob> seen = new AtomicReference<>();
        worker = builder().handler("import", ctx -> {
            seen.set(ctx.bodyAs(ImportJob.class));
            ctx.succeeded(7);
            ctx.failed(2);
        }).build();
        UUID id = UUID.randomUUID();

        WorkerResponse response = worker.handle(start("import", id, "{\"file\":\"a.csv\"}",
                Map.of("X-Task-Start-Ack-Required", "true")));

        assertEquals(202, response.status());
        JsonNode cancel = json(response.body());
        assertEquals("Webhook", cancel.get("kind").asString());
        assertEquals("http://worker:8080/arcrun/cancel/" + id, cancel.get("params").get("url").asString());
        assertEquals("shh", cancel.get("params").get("headers").get(ArcRunWebhooks.SECRET_HEADER).asString());

        FakeArcRun.Call done = arcrun.await(c -> c.body().contains("Success"));
        assertEquals("PATCH", done.method());
        assertEquals("/task/" + id, done.path());
        assertEquals("Bearer tok", done.auth());
        JsonNode body = client.jsonMapper().readTree(done.body());
        assertEquals(7, body.get("new_success").asInt());
        assertEquals(2, body.get("new_failures").asInt());
        assertEquals("{\"status\":\"Running\"}", arcrun.calls.get(0).body(), "ACK is sent first and alone");
        assertEquals(2, arcrun.calls.size());
        assertEquals("a.csv", seen.get().file());
    }

    @Test
    void exceptionReportsFailureReason() throws Exception {
        worker = builder().handler("import", ctx -> {
            throw new TaskFailedException("bad header on line 3");
        }).build();
        UUID id = UUID.randomUUID();
        worker.handle(start("import", id, "", Map.of()));
        FakeArcRun.Call done = arcrun.await(c -> c.body().contains("Failure"));
        JsonNode body = client.jsonMapper().readTree(done.body());
        assertEquals("bad header on line 3", body.get("failure_reason").asString());
        assertFalse(arcrun.calls.stream().anyMatch(c -> c.body().contains("Running")), "no ACK unless requested");
    }

    @Test
    void duplicateStartRunsOnce() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        worker = builder().handler("import", ctx -> runs.incrementAndGet()).build();
        UUID id = UUID.randomUUID();
        assertEquals(202, worker.handle(start("import", id, "", Map.of())).status());
        assertEquals(202, worker.handle(start("import", id, "", Map.of())).status());
        arcrun.await(c -> c.body().contains("Success"));
        Thread.sleep(100);
        assertEquals(1, runs.get());
    }

    @Test
    void rejectsBadSecretAndUnknownKind() {
        worker = builder().handler("import", ctx -> { }).build();
        UUID id = UUID.randomUUID();
        WorkerRequest wrong = new WorkerRequest("POST", "/arcrun/start/import", null,
                Map.of("X-ArcRun-Worker-Secret", List.of("nope"), "X-Task-Id", List.of(id.toString())), null);
        assertEquals(401, worker.handle(wrong).status());
        assertEquals(404, worker.handle(start("other", id, "", Map.of())).status());
        assertEquals(404, worker.handle(new WorkerRequest("POST", "/elsewhere/start/import", null, Map.of(), null))
                .status());
    }

    @Test
    void taskIdFromHandleNeverRedirectsCallbacks() throws Exception {
        worker = builder().handler("import", ctx -> { }).build();
        UUID id = UUID.randomUUID();
        WorkerRequest request = new WorkerRequest("POST", "/arcrun/start/import",
                "handle=http%3A%2F%2Fevil.example%2Ftask%2F" + id,
                Map.of("X-ArcRun-Worker-Secret", List.of("shh")), null);
        assertEquals(202, worker.handle(request).status());
        FakeArcRun.Call done = arcrun.await(c -> c.body().contains("Success"));
        assertEquals("/task/" + id, done.path(), "callback goes to the configured ArcRun, not the handle host");
    }

    @Test
    void cancelStopsHandlerWithoutFinalReport() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        worker = builder().handler("import", ctx -> {
            started.countDown();
            try {
                while (true) {
                    ctx.throwIfCancelled();
                    Thread.sleep(5);
                }
            } finally {
                finished.countDown();
            }
        }).build();
        UUID id = UUID.randomUUID();
        worker.handle(start("import", id, "", Map.of()));
        assertTrue(started.await(5, TimeUnit.SECONDS));
        WorkerRequest cancel = new WorkerRequest("POST", "/arcrun/cancel/" + id, null,
                Map.of("X-ArcRun-Worker-Secret", List.of("shh")), null);
        assertEquals(200, worker.handle(cancel).status());
        assertTrue(finished.await(5, TimeUnit.SECONDS));
        Thread.sleep(100);
        assertTrue(arcrun.calls.isEmpty(), "canceled task is not reported: " + arcrun.calls);
        assertEquals(0, worker.runningTasks());
    }

    @Test
    void periodicFlushSendsProgressAndConflictIsSwallowed() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        worker = builder().progressFlushInterval(Duration.ofMillis(50)).handler("import", ctx -> {
            ctx.succeeded(3);
            release.await(5, TimeUnit.SECONDS);
        }).build();
        arcrun.statusWhenBodyContains.put("Success", 409);
        UUID id = UUID.randomUUID();
        worker.handle(start("import", id, "", Map.of()));
        FakeArcRun.Call flush = arcrun.await(c -> c.body().equals("{\"new_success\":3}"));
        assertEquals("PATCH", flush.method());
        release.countDown();
        FakeArcRun.Call done = arcrun.await(c -> c.body().contains("Success"));
        assertFalse(done.body().contains("new_success"), "counters already flushed are not resent");
        Thread.sleep(100);
        assertEquals(1, arcrun.calls.stream().filter(c -> c.body().contains("Success")).count(), "409 not retried");
    }

    @Test
    void eventsAreParsedDeduplicatedAndRetriedOnFailure() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicReference<ArcRunEvent> last = new AtomicReference<>();
        worker = builder().onEvent("batch-done", ev -> {
            last.set(ev);
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("db down");
            }
        }).build();
        UUID batch = UUID.randomUUID();
        String body = """
                {"arcrun":{"batch_id":"%s","counts":{"success":8,"failure":1,"canceled":1},
                 "completed_at":"2026-10-01T10:00:00Z","trigger":"batch_complete"}}
                """.formatted(batch);
        WorkerRequest request = new WorkerRequest("POST", "/arcrun/events/batch-done", null,
                Map.of("X-ArcRun-Worker-Secret", List.of("shh"), "Idempotency-Key",
                        List.of("batch:" + batch + ":complete"), "X-Task-Trigger", List.of("batch_complete")),
                body.getBytes(StandardCharsets.UTF_8));

        assertEquals(500, worker.handle(request).status());
        assertEquals(200, worker.handle(request).status());
        assertEquals(200, worker.handle(request).status());
        assertEquals(2, attempts.get(), "the duplicate after success is not redelivered to the listener");
        ArcRunEvent ev = last.get();
        assertTrue(ev.isBatchComplete());
        assertEquals(batch, ev.batchId());
        assertEquals(8L, ev.counts().get("success"));
    }

    @Test
    void endEventCarriesTaskStatus() {
        AtomicReference<ArcRunEvent> last = new AtomicReference<>();
        worker = builder().onEvent("done", last::set).build();
        UUID id = UUID.randomUUID();
        WorkerRequest request = new WorkerRequest("POST", "/arcrun/events/done", null,
                Map.of("X-ArcRun-Worker-Secret", List.of("shh"), "X-Task-Id", List.of(id.toString()),
                        "X-Task-Trigger", List.of("end"), "Idempotency-Key", List.of(id + ":end:failure")),
                "{\"job\":\"import\",\"arcrun\":{\"status\":\"Failure\",\"ended_at\":\"2026-10-01T10:00:00Z\",\"trigger\":\"end\"}}"
                        .getBytes(StandardCharsets.UTF_8));
        assertEquals(200, worker.handle(request).status());
        assertEquals(TaskStatus.FAILURE, last.get().status());
        assertEquals(id, last.get().taskId());
        assertEquals("import", last.get().body().get("job").asString());
    }

    @Test
    void webhooksCarrySecretAndEncodedNames() {
        worker = builder().build();
        var wh = worker.webhooks().start("my kind", Map.of("x", 1));
        assertEquals("http://worker:8080/arcrun/start/my%20kind", wh.url());
        assertEquals("shh", wh.headers().get(ArcRunWebhooks.SECRET_HEADER));
        assertEquals("http://worker:8080/arcrun/events/done", worker.webhooks().event("done").url());
    }
}
