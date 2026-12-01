package org.tinyest.arcrun.worker;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.locks.ReentrantLock;
import org.tinyest.arcrun.client.ArcRunClient;
import org.tinyest.arcrun.client.model.TaskUpdate;
import tools.jackson.databind.JsonNode;

/**
 * Per-execution view of a task handed to a {@link TaskHandler}. Thread-safe: progress can be reported from
 * several threads.
 */
public final class TaskContext {

    private final UUID taskId;
    private final String kind;
    private final JsonNode body;
    private final boolean startAckRequired;
    private final String idempotencyKey;
    private final Map<String, String> headers;
    private final ArcRunClient client;
    private final ProgressReporter reporter;

    private volatile boolean cancelled;
    private volatile Future<?> future;

    TaskContext(UUID taskId, String kind, JsonNode body, boolean startAckRequired, String idempotencyKey,
            Map<String, String> headers, ArcRunClient client) {
        this.taskId = taskId;
        this.kind = kind;
        this.body = body;
        this.startAckRequired = startAckRequired;
        this.idempotencyKey = idempotencyKey;
        this.headers = Map.copyOf(headers);
        this.client = client;
        this.reporter = new ProgressReporter(this);
    }

    public UUID taskId() {
        return taskId;
    }

    public String kind() {
        return kind;
    }

    /** The {@code on_start} webhook body configured at task creation ({@code MissingNode} when absent). */
    public JsonNode body() {
        return body;
    }

    public <T> T bodyAs(Class<T> type) {
        return client.jsonMapper().treeToValue(body, type);
    }

    /** Start request header (lower-case name lookup), or {@code null}. */
    public String header(String name) {
        return headers.get(name.toLowerCase(java.util.Locale.ROOT));
    }

    public boolean startAckRequired() {
        return startAckRequired;
    }

    public String idempotencyKey() {
        return idempotencyKey;
    }

    /** Client configured with the worker's ArcRun base URL and credentials. */
    public ArcRunClient client() {
        return client;
    }

    public boolean isCancelled() {
        return cancelled;
    }

    /** Throws {@link TaskCancelledException} once ArcRun canceled the task; call it between work units. */
    public void throwIfCancelled() {
        if (cancelled) {
            throw new TaskCancelledException(taskId);
        }
    }

    /** Records processed items. Batched and sent periodically, and always with the final report. */
    public void progress(int newSuccess, int newFailures) {
        reporter.add(newSuccess, newFailures);
    }

    public void succeeded(int items) {
        progress(items, 0);
    }

    public void failed(int items) {
        progress(0, items);
    }

    /** Sends pending progress now (blocking). The periodic flush makes this optional. */
    public void flushProgress() {
        reporter.flush();
    }

    /** Replaces the task's metadata (full replace, not a merge) immediately. */
    public void replaceMetadata(Object metadata) {
        client.tasks().update(taskId, TaskUpdate.empty().withMetadata(Objects.requireNonNull(metadata)));
    }

    /** Updates the expected item count (also refreshes a Capacity rule's charge on admission of later tasks). */
    public void expectedCount(int count) {
        client.tasks().update(taskId, TaskUpdate.empty().withExpectedCount(count));
    }

    void cancel() {
        cancelled = true;
    }

    void future(Future<?> f) {
        this.future = f;
    }

    Future<?> future() {
        return future;
    }

    ProgressReporter reporter() {
        return reporter;
    }

    /** Batches counter increments; sends are serialized so a flush never races the final report. */
    static final class ProgressReporter {

        private final TaskContext ctx;
        private final ReentrantLock sendLock = new ReentrantLock();
        private int pendingSuccess;
        private int pendingFailures;
        private boolean closed;

        ProgressReporter(TaskContext ctx) {
            this.ctx = ctx;
        }

        synchronized void add(int success, int failures) {
            if (success < 0 || failures < 0) {
                throw new IllegalArgumentException("progress increments are non-negative");
            }
            if (!closed) {
                pendingSuccess = Math.addExact(pendingSuccess, success);
                pendingFailures = Math.addExact(pendingFailures, failures);
            }
        }

        synchronized boolean dirty() {
            return !closed && (pendingSuccess > 0 || pendingFailures > 0);
        }

        private synchronized int[] drain() {
            int[] snapshot = {pendingSuccess, pendingFailures};
            pendingSuccess = 0;
            pendingFailures = 0;
            return snapshot;
        }

        private synchronized void restore(int[] snapshot) {
            pendingSuccess += snapshot[0];
            pendingFailures += snapshot[1];
        }

        /** Intermediate flush; failures keep the counters for the next attempt or the final report. */
        void flush() {
            sendLock.lock();
            try {
                if (!dirty()) {
                    return;
                }
                int[] snapshot = drain();
                try {
                    ctx.client.tasks().update(ctx.taskId, TaskUpdate.progress(snapshot[0], snapshot[1]));
                } catch (org.tinyest.arcrun.client.ArcRunConflictException
                        | org.tinyest.arcrun.client.ArcRunNotFoundException gone) {
                    // Task is no longer active (canceled, timed out): stop the handler cooperatively.
                    ctx.cancel();
                    synchronized (this) {
                        closed = true;
                    }
                } catch (RuntimeException e) {
                    restore(snapshot);
                    throw e;
                }
            } finally {
                sendLock.unlock();
            }
        }

        /** Builds the final update carrying all remaining counters, and closes the reporter. */
        TaskUpdate finish(TaskUpdate terminal) {
            sendLock.lock();
            try {
                synchronized (this) {
                    closed = true;
                    return terminal.withCounters(pendingSuccess, pendingFailures);
                }
            } finally {
                sendLock.unlock();
            }
        }
    }
}
