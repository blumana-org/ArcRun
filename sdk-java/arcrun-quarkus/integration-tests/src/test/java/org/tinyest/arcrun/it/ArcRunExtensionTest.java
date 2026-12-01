package org.tinyest.arcrun.it;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.tinyest.arcrun.client.ArcRunClient;
import org.tinyest.arcrun.client.model.BatchRequest;
import org.tinyest.arcrun.client.model.CreatedBatch;
import org.tinyest.arcrun.client.model.NewTask;
import org.tinyest.arcrun.client.model.TaskDetails;
import org.tinyest.arcrun.client.model.TaskStatus;
import org.tinyest.arcrun.worker.ArcRunEvent;
import org.tinyest.arcrun.worker.ArcRunWebhooks;

/** End to end against a real ArcRun started by Dev Services. */
@QuarkusTest
class ArcRunExtensionTest {

    @Inject
    ArcRunClient client;

    @Inject
    ArcRunWebhooks webhooks;

    @Inject
    EventSink sink;

    @Test
    void successReportsCountersAndFiresEvents() {
        CreatedBatch batch = client.tasks().create(BatchRequest.builder()
                .task(NewTask.builder("a", "import-ok", "import")
                        .onStart(webhooks.start("import", new ImportJobs.ImportRequest(5, false)))
                        .onSuccess(webhooks.event("audit"))
                        .expectedCount(5))
                .onBatchComplete(webhooks.event("audit"))
                .build());
        UUID id = batch.tasks().get(0).id();

        TaskDetails done = awaitTerminal(id);
        assertEquals(TaskStatus.SUCCESS, done.status(), () -> "failure_reason=" + done.failureReason());
        assertEquals(5, done.success());
        assertEquals(0, done.failures());

        await(() -> sink.events().stream().anyMatch(e -> e.isEnd() && id.equals(e.taskId())), "end event");
        await(() -> sink.events().stream()
                .anyMatch(e -> e.isBatchComplete() && batch.batchId().equals(e.batchId())), "batch_complete event");
        ArcRunEvent end = sink.events().stream().filter(e -> e.isEnd() && id.equals(e.taskId())).findFirst()
                .orElseThrow();
        assertEquals(TaskStatus.SUCCESS, end.status());
    }

    @Test
    void handlerExceptionReportsFailureWithStartAck() {
        CreatedBatch batch = client.tasks().create(BatchRequest.builder()
                .task(NewTask.builder("a", "import-ko", "import")
                        .onStart(webhooks.start("import", new ImportJobs.ImportRequest(2, true)))
                        .requireStartAck(true))
                .build());
        TaskDetails done = awaitTerminal(batch.tasks().get(0).id());

        assertEquals(TaskStatus.FAILURE, done.status());
        assertTrue(done.failureReason().contains("asked to fail after 2 items"), done.failureReason());
        assertEquals(2, done.success());
        assertTrue(done.startedAt() != null, "the ACK must have recorded a start time");
    }

    @Test
    void endpointRejectsMissingSecret() {
        given().contentType("application/json").body("{}")
                .post("/arcrun/start/noop?handle=http://x/task/" + UUID.randomUUID())
                .then().statusCode(401);
    }

    @Test
    void readinessIncludesArcRun() {
        given().get("/q/health/ready").then().statusCode(200).body(containsString("ArcRun"));
    }

    private TaskDetails awaitTerminal(UUID id) {
        TaskDetails[] last = new TaskDetails[1];
        await(() -> {
            last[0] = client.tasks().get(id).orElseThrow();
            return last[0].status().isTerminal();
        }, "task " + id + " terminal");
        return last[0];
    }

    private static void await(Supplier<Boolean> condition, String what) {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(30));
        while (Instant.now().isBefore(deadline)) {
            if (condition.get()) {
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
        throw new AssertionError("timed out waiting for " + what);
    }
}
