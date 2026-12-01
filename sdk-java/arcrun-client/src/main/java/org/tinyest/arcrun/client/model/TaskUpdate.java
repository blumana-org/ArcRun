package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Body of {@code PATCH /task/{id}}. Counters are increments. {@code metadata} replaces the whole
 * stored value. A Failure needs a reason.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record TaskUpdate(
        TaskStatus status,
        @JsonProperty("new_success") Integer newSuccess,
        @JsonProperty("new_failures") Integer newFailures,
        @JsonProperty("failure_reason") String failureReason,
        Object metadata,
        @JsonProperty("expected_count") Integer expectedCount,
        Integer priority) {

    public static TaskUpdate empty() {
        return new TaskUpdate(null, null, null, null, null, null, null);
    }

    public static TaskUpdate succeeded() {
        return empty().withStatus(TaskStatus.SUCCESS);
    }

    public static TaskUpdate failed(String reason) {
        if (reason == null || reason.isBlank()) {
            throw new IllegalArgumentException("a Failure report needs a reason");
        }
        return new TaskUpdate(TaskStatus.FAILURE, null, null, reason, null, null, null);
    }

    /** Start acknowledgment. ArcRun requires it to be sent alone. */
    public static TaskUpdate startAck() {
        return empty().withStatus(TaskStatus.RUNNING);
    }

    public static TaskUpdate progress(int newSuccess, int newFailures) {
        return empty().withCounters(newSuccess, newFailures);
    }

    public TaskUpdate withStatus(TaskStatus newStatus) {
        return new TaskUpdate(newStatus, newSuccess, newFailures, failureReason, metadata, expectedCount, priority);
    }

    /** Adds item counters; zero values are omitted. */
    public TaskUpdate withCounters(int success, int failures) {
        if (success < 0 || failures < 0) {
            throw new IllegalArgumentException("counters are non-negative increments");
        }
        return new TaskUpdate(status, success == 0 ? null : success, failures == 0 ? null : failures,
                failureReason, metadata, expectedCount, priority);
    }

    /** Replaces the task's metadata entirely (keys left out are dropped). */
    public TaskUpdate withMetadata(Object newMetadata) {
        return new TaskUpdate(status, newSuccess, newFailures, failureReason, newMetadata, expectedCount, priority);
    }

    public TaskUpdate withExpectedCount(int count) {
        return new TaskUpdate(status, newSuccess, newFailures, failureReason, metadata, count, priority);
    }

    public TaskUpdate withPriority(int newPriority) {
        return new TaskUpdate(status, newSuccess, newFailures, failureReason, metadata, expectedCount, newPriority);
    }
}
