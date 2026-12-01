package org.tinyest.arcrun.client;

import java.net.http.HttpResponse;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.tinyest.arcrun.client.model.BatchRequest;
import org.tinyest.arcrun.client.model.CreatedBatch;
import org.tinyest.arcrun.client.model.PageRequest;
import org.tinyest.arcrun.client.model.TaskDetails;
import org.tinyest.arcrun.client.model.TaskQuery;
import org.tinyest.arcrun.client.model.TaskSummary;
import org.tinyest.arcrun.client.model.TaskUpdate;
import tools.jackson.core.type.TypeReference;

/** Task endpoints ({@code /task}). Obtain it with {@link ArcRunClient#tasks()}. */
public final class TasksApi {

    private static final TypeReference<List<TaskSummary>> TASK_LIST = new TypeReference<>() { };

    private final Transport transport;

    TasksApi(Transport transport) {
        this.transport = transport;
    }

    /**
     * Creates a batch of tasks atomically ({@code POST /task}).
     *
     * @throws ArcRunBadRequestException when a task, dependency, rule or action is invalid
     */
    public CreatedBatch create(BatchRequest request) {
        HttpResponse<byte[]> response = transport.exchange("POST", "/task", null, request, 201, 204);
        UUID batchId = response.headers().firstValue("X-Batch-ID").map(UUID::fromString)
                .orElseThrow(() -> new ArcRunException("ArcRun response has no X-Batch-ID header"));
        List<TaskSummary> tasks = response.statusCode() == 204 ? List.of() : transport.read(response, TASK_LIST);
        return new CreatedBatch(batchId, tasks);
    }

    /** Reads a task, including archived ones. Empty for unknown or purged ids. */
    public Optional<TaskDetails> get(UUID taskId) {
        HttpResponse<byte[]> response = transport.exchange("GET", "/task/" + taskId, null, null, 200, 404);
        return response.statusCode() == 404 ? Optional.empty() : Optional.of(transport.read(response, TaskDetails.class));
    }

    /** One page of tasks matching {@code query}. Archived tasks are not listed. */
    public List<TaskSummary> list(TaskQuery query, PageRequest page) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("page", Integer.toString(page.page()));
        params.put("page_size", Integer.toString(page.size()));
        params.put("name", query.name());
        params.put("kind", query.kind());
        params.put("status", query.status() == null ? null : query.status().wireName());
        params.put("timeout", query.timeout() == null ? null : query.timeout().toString());
        params.put("batch_id", query.batchId() == null ? null : query.batchId().toString());
        params.put("metadata", query.metadata() == null ? null : transport.json().writeValueAsString(query.metadata()));
        return transport.read(transport.exchange("GET", "/task", params, null, 200), TASK_LIST);
    }

    /** Every task matching {@code query}, fetched page by page as the stream is consumed. */
    public Stream<TaskSummary> stream(TaskQuery query) {
        return Pages.stream(PageRequest.DEFAULT_SIZE, page -> list(query, page));
    }

    /**
     * Applies an update ({@code PATCH /task/{id}}). Repeating the same terminal status is a no-op.
     *
     * @throws ArcRunConflictException when the task's state does not accept the update
     * @throws ArcRunNotFoundException when the task is unknown, archived, or (without status)
     *     not in Claimed/AwaitingStartAck/Running
     */
    public void update(UUID taskId, TaskUpdate update) {
        transport.exchange("PATCH", "/task/" + taskId, null, update, 200);
    }

    /** Reports Success. */
    public void succeed(UUID taskId) {
        update(taskId, TaskUpdate.succeeded());
    }

    /** Reports Failure with a reason. */
    public void fail(UUID taskId, String reason) {
        update(taskId, TaskUpdate.failed(reason));
    }

    /** Sends the start acknowledgment of a task created with {@code require_start_ack}. */
    public void ackStart(UUID taskId) {
        update(taskId, TaskUpdate.startAck());
    }

    /**
     * Queues counter increments ({@code PUT /task/{id}}). Accepted increments are flushed
     * asynchronously: this does not prove the task exists, and an increment sent just before
     * completion may land after the task is terminal and be dropped. Send final counts with the
     * completion {@link #update} instead.
     */
    public void addProgress(UUID taskId, int newSuccess, int newFailures) {
        if (newSuccess < 0 || newFailures < 0 || newSuccess + newFailures == 0) {
            throw new IllegalArgumentException("increments must be non-negative and at least one positive");
        }
        Map<String, Integer> body = new LinkedHashMap<>();
        body.put("new_success", newSuccess);
        body.put("new_failures", newFailures);
        transport.exchange("PUT", "/task/" + taskId, null, body, 202);
    }

    /** Cancels a non-terminal task; children requiring its success fail. */
    public void cancel(UUID taskId) {
        transport.exchange("DELETE", "/task/" + taskId, null, null, 200);
    }

    /** Pauses a Pending or Waiting task. */
    public void pause(UUID taskId) {
        transport.exchange("PATCH", "/task/pause/" + taskId, null, null, 200);
    }

    /** Resumes a Paused task. */
    public void resume(UUID taskId) {
        transport.exchange("PATCH", "/task/resume/" + taskId, null, null, 200);
    }
}
