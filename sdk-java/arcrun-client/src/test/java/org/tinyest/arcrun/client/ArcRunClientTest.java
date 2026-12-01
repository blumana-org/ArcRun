package org.tinyest.arcrun.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.tinyest.arcrun.client.model.BatchRequest;
import org.tinyest.arcrun.client.model.CreatedBatch;
import org.tinyest.arcrun.client.model.Matcher;
import org.tinyest.arcrun.client.model.NewTask;
import org.tinyest.arcrun.client.model.PageRequest;
import org.tinyest.arcrun.client.model.Rule;
import org.tinyest.arcrun.client.model.TaskDetails;
import org.tinyest.arcrun.client.model.TaskQuery;
import org.tinyest.arcrun.client.model.TaskStatus;
import org.tinyest.arcrun.client.model.TaskSummary;
import org.tinyest.arcrun.client.model.Webhook;
import tools.jackson.databind.JsonNode;

class ArcRunClientTest {

    private static final UUID TASK = UUID.fromString("019a0000-0000-7000-8000-00000000000a");
    private static final UUID BATCH = UUID.fromString("019a0000-0000-7000-8000-000000000001");
    private static final String TASK_JSON = """
            {"id":"%s","name":"Import","kind":"import","status":"AwaitingStartAck",
             "created_at":"2026-10-01T10:00:00.123456Z","started_at":null,"ended_at":null,
             "success":0,"failures":0,"expected_count":100,"batch_id":"%s",
             "dead_end_barrier":false,"priority":0,"some_future_field":true}
            """.formatted(TASK, BATCH);

    private StubServer server;
    private ArcRunClient client;

    @BeforeEach
    void setUp() throws Exception {
        server = new StubServer();
        client = ArcRunClient.builder().baseUrl(server.url() + "/").bearerToken("s3cret")
                .requestTimeout(Duration.ofSeconds(5)).build();
    }

    @AfterEach
    void tearDown() {
        server.close();
    }

    @Test
    void createSendsObjectBodyWithWireNames() {
        server.reply(201, "[" + TASK_JSON + "]", Map.of("X-Batch-ID", BATCH.toString()));

        CreatedBatch batch = client.tasks().create(BatchRequest.builder()
                .scope("daily-import")
                .metadata(Map.of("tenant_id", "acme"))
                .requireStartAck(true)
                .onBatchComplete(Webhook.post("https://w/done"))
                .task(NewTask.builder("import", "Import", "import")
                        .onStart(Webhook.post("https://w/start").withHeader("X-Secret", "x").withBody(Map.of("a", 1)))
                        .timeoutSeconds(300)
                        .expectedCount(100)
                        .rule(Rule.concurrency(2, "import", "tenant_id"))
                        .rule(Rule.capacity(500, "import"))
                        .dedupe(Matcher.of(TaskStatus.PENDING, "import", "tenant_id")))
                .task(NewTask.builder("index", "Index", "index")
                        .onStart(Webhook.post("https://w/index"))
                        .dependsOn("import")
                        .runsAfter("import"))
                .build());

        assertEquals(BATCH, batch.batchId());
        assertEquals(1, batch.tasks().size());
        TaskSummary task = batch.tasks().get(0);
        assertEquals(TaskStatus.AWAITING_START_ACK, task.status());
        assertEquals(100, task.expectedCount());
        assertNull(task.startedAt());

        StubServer.Recorded request = server.last();
        assertEquals("POST", request.method());
        assertEquals("/task", request.path());
        assertEquals("Bearer s3cret", request.header("Authorization"));
        JsonNode body = client.jsonMapper().readTree(request.body());
        assertEquals("daily-import", body.get("scope").asString());
        assertTrue(body.get("require_start_ack").asBoolean());
        assertEquals("Webhook", body.get("on_batch_complete").get(0).get("kind").asString());
        JsonNode first = body.get("tasks").get(0);
        assertEquals("Post", first.get("on_start").get("params").get("verb").asString());
        assertEquals("x", first.get("on_start").get("params").get("headers").get("X-Secret").asString());
        assertEquals(300, first.get("timeout").asInt());
        assertEquals("Concurency", first.get("rules").get(0).get("type").asString());
        assertEquals(2, first.get("rules").get(0).get("max_concurency").asInt());
        assertEquals("Running", first.get("rules").get(0).get("matcher").get("status").asString());
        assertEquals("Capacity", first.get("rules").get(1).get("type").asString());
        assertEquals("Pending", first.get("dedupe_strategy").get(0).get("status").asString());
        assertFalse(first.has("dependencies"), "empty lists are omitted");
        assertFalse(first.has("priority"), "unset optionals are omitted");
        JsonNode deps = body.get("tasks").get(1).get("dependencies");
        assertTrue(deps.get(0).get("requires_success").asBoolean());
        assertFalse(deps.get(1).get("requires_success").asBoolean());
    }

    @Test
    void allDeduplicatedBatchReturnsEmptyTasks() {
        server.reply(204, "", Map.of("X-Batch-ID", BATCH.toString()));
        CreatedBatch batch = client.tasks().create(BatchRequest.of(
                NewTask.builder("a", "A", "k").onStart(Webhook.post("https://w")).build()));
        assertTrue(batch.allDeduplicated());
        assertEquals(BATCH, batch.batchId());
    }

    @Test
    void validationErrorExposesDetailsAndBatchId() {
        server.reply(400, """
                {"error":"Validation failed","batch_id":"%s","details":["Task name cannot be empty"]}
                """.formatted(BATCH));
        ArcRunBadRequestException e = assertThrows(ArcRunBadRequestException.class, () -> client.tasks().create(
                BatchRequest.of(NewTask.builder("a", " ", "k").onStart(Webhook.post("https://w")).build())));
        assertEquals(List.of("Task name cannot be empty"), e.details());
        assertEquals(BATCH, e.batchId().orElseThrow());
    }

    @Test
    void conflictExposesCurrentStatus() {
        server.reply(409, """
                {"error":"Task cannot accept the requested transition","current_status":"Canceled"}
                """);
        ArcRunConflictException e = assertThrows(ArcRunConflictException.class, () -> client.tasks().succeed(TASK));
        assertEquals(TaskStatus.CANCELED, e.currentStatus().orElseThrow());
        assertEquals("{\"status\":\"Success\"}", server.last().body());
        assertEquals("/task/" + TASK, server.last().path());
    }

    @Test
    void plainTextErrorsAreMapped() {
        server.reply(400, "At least one of new_success or new_failures must be non-zero");
        ArcRunBadRequestException e = assertThrows(ArcRunBadRequestException.class,
                () -> client.tasks().pause(TASK));
        assertTrue(e.getMessage().contains("must be non-zero"));
        server.reply(401, "");
        assertThrows(ArcRunUnauthorizedException.class, () -> client.tasks().cancel(TASK));
        server.reply(500, "boom");
        ArcRunApiException other = assertThrows(ArcRunApiException.class, () -> client.tasks().resume(TASK));
        assertEquals(500, other.statusCode());
    }

    @Test
    void getReturnsEmptyOn404AndParsesDetails() {
        server.reply(404, "{\"error\":\"Task not found\"}");
        assertTrue(client.tasks().get(TASK).isEmpty());

        server.reply(200, """
                {"id":"%s","name":"Import","kind":"import","status":"Failure","timeout":60,
                 "require_start_ack":true,
                 "rules":[{"type":"Capacity","max_capacity":5,"matcher":{"status":"Running","kind":"import","fields":[]}}],
                 "metadata":{"tenant_id":"acme"},
                 "actions":[{"kind":"Webhook","trigger":"Start","params":{"url":"https://w","verb":"Post"}}],
                 "created_at":"2026-10-01T10:00:00Z","started_at":null,"ended_at":"2026-10-01T10:01:00Z",
                 "last_updated":"2026-10-01T10:01:00Z","success":0,"failures":0,"expected_count":null,
                 "failure_reason":"Start ACK timeout","batch_id":"%s","dead_end_barrier":false,"priority":3}
                """.formatted(TASK, BATCH));
        TaskDetails details = client.tasks().get(TASK).orElseThrow();
        assertEquals(TaskStatus.FAILURE, details.status());
        assertEquals("Start ACK timeout", details.failureReason());
        assertEquals(5, ((org.tinyest.arcrun.client.model.CapacityRule) details.rules().get(0)).maxCapacity());
        assertEquals("acme", details.metadata().get("tenant_id").asString());
        assertEquals(org.tinyest.arcrun.client.model.TriggerKind.START, details.actions().get(0).trigger());
    }

    @Test
    void listEncodesFilters() {
        server.reply(200, "[]");
        client.tasks().list(TaskQuery.all().withStatus(TaskStatus.RUNNING).withKind("im port")
                .withMetadata(Map.of("tenant_id", "acme")), PageRequest.of(2, 10));
        String query = server.last().query();
        assertTrue(query.contains("page=2&page_size=10"), query);
        assertTrue(query.contains("status=Running"), query);
        assertTrue(query.contains("kind=im+port"), query);
        assertTrue(query.contains("metadata=%7B%22tenant_id%22%3A%22acme%22%7D"), query);
        assertFalse(query.contains("name="), query);
    }

    @Test
    void streamStopsOnEmptyPage() {
        server.reply(200, "[" + TASK_JSON + "," + TASK_JSON + "]").reply(200, "[" + TASK_JSON + "]").reply(200, "[]");
        assertEquals(3, client.tasks().stream(TaskQuery.all()).count());
        assertEquals(3, server.requests.size());
    }

    @Test
    void progressUsesPutAndValidates() {
        server.reply(202, "Queued");
        client.tasks().addProgress(TASK, 5, 0);
        assertEquals("PUT", server.last().method());
        assertEquals("{\"new_success\":5,\"new_failures\":0}", server.last().body());
        assertThrows(IllegalArgumentException.class, () -> client.tasks().addProgress(TASK, 0, 0));
    }

    @Test
    void readinessMaps503ToFalse() {
        server.reply(503, "{\"status\":\"unavailable\"}");
        assertFalse(client.isReady());
        server.reply(200, "{\"status\":\"ready\"}");
        assertTrue(client.isReady());
    }

    @Test
    void noAuthorizationHeaderWithoutToken() {
        ArcRunClient anonymous = ArcRunClient.builder().baseUrl(server.url()).build();
        server.reply(200, "{\"status\":\"ok\",\"database\":\"healthy\",\"pool_size\":10,\"pool_idle\":9}");
        assertTrue(anonymous.health().isOk());
        assertNull(server.last().header("Authorization"));
    }

    @Test
    void transportFailureIsWrapped() {
        ArcRunClient dead = ArcRunClient.builder().baseUrl("http://127.0.0.1:1").build();
        assertThrows(ArcRunTransportException.class, dead::health);
    }
}
