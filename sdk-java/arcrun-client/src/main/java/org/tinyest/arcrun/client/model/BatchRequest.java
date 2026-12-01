package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * Body of {@code POST /task}: the tasks of one batch plus optional batch identity and completion
 * webhooks. Creation is atomic: every task is inserted or none is.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record BatchRequest(
        List<NewTask> tasks,
        @JsonProperty("require_start_ack") Boolean requireStartAck,
        @JsonProperty("on_batch_complete") List<Action> onBatchComplete,
        String scope,
        Object metadata) {

    public BatchRequest {
        Objects.requireNonNull(tasks, "tasks");
        tasks = List.copyOf(tasks);
        onBatchComplete = onBatchComplete == null || onBatchComplete.isEmpty() ? null : List.copyOf(onBatchComplete);
    }

    public static Builder builder() {
        return new Builder();
    }

    /** A batch with only tasks and no batch-level settings. */
    public static BatchRequest of(NewTask... tasks) {
        return builder().tasks(List.of(tasks)).build();
    }

    public static final class Builder {
        private final List<NewTask> tasks = new ArrayList<>();
        private Boolean requireStartAck;
        private final List<Action> onBatchComplete = new ArrayList<>();
        private String scope;
        private Object metadata;

        private Builder() {
        }

        /** Appends a task. Dependencies may only reference tasks appended before it. */
        public Builder task(NewTask task) {
            tasks.add(Objects.requireNonNull(task, "task"));
            return this;
        }

        public Builder task(NewTask.Builder task) {
            return task(task.build());
        }

        public Builder tasks(Collection<NewTask> more) {
            more.forEach(this::task);
            return this;
        }

        /** Default for tasks that do not set {@code requireStartAck} themselves. */
        public Builder requireStartAck(boolean required) {
            this.requireStartAck = required;
            return this;
        }

        /** Called once every inserted task is terminal. Delivery may repeat. */
        public Builder onBatchComplete(Webhook webhook) {
            onBatchComplete.add(Action.webhook(webhook));
            return this;
        }

        /** Batch identity, exact-match filterable in {@code GET /batches} (max 255 bytes). */
        public Builder scope(String scope) {
            this.scope = scope;
            return this;
        }

        /** Batch metadata (max 64 KiB), independent of task metadata. */
        public Builder metadata(Object metadata) {
            this.metadata = metadata;
            return this;
        }

        public BatchRequest build() {
            if (tasks.isEmpty()) {
                throw new IllegalStateException("a batch needs at least one task");
            }
            return new BatchRequest(tasks, requireStartAck, onBatchComplete, scope, metadata);
        }
    }
}
