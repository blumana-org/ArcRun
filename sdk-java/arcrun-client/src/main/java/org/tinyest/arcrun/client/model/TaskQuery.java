package org.tinyest.arcrun.client.model;

import java.util.UUID;

/**
 * Filters of {@code GET /task}, combined with AND. {@code name} and {@code kind} match substrings;
 * {@code metadata} matches by JSON containment.
 */
public record TaskQuery(String name, String kind, TaskStatus status, Integer timeout, UUID batchId, Object metadata) {

    public static TaskQuery all() {
        return new TaskQuery(null, null, null, null, null, null);
    }

    public TaskQuery withName(String value) {
        return new TaskQuery(value, kind, status, timeout, batchId, metadata);
    }

    public TaskQuery withKind(String value) {
        return new TaskQuery(name, value, status, timeout, batchId, metadata);
    }

    public TaskQuery withStatus(TaskStatus value) {
        return new TaskQuery(name, kind, value, timeout, batchId, metadata);
    }

    public TaskQuery withTimeout(int seconds) {
        return new TaskQuery(name, kind, status, seconds, batchId, metadata);
    }

    public TaskQuery withBatchId(UUID value) {
        return new TaskQuery(name, kind, status, timeout, value, metadata);
    }

    /** Matches tasks whose metadata contains this JSON value (a Map, record or JsonNode). */
    public TaskQuery withMetadata(Object value) {
        return new TaskQuery(name, kind, status, timeout, batchId, value);
    }
}
