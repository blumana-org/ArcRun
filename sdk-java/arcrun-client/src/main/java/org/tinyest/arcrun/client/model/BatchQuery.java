package org.tinyest.arcrun.client.model;

import java.time.Instant;

/**
 * Filters of {@code GET /batches}, combined with AND. Task filters ({@code name}, {@code kind},
 * {@code status}, dates) must all match the same task for its batch to qualify.
 */
public record BatchQuery(
        String name,
        String kind,
        TaskStatus status,
        Instant createdAfter,
        Instant createdBefore,
        String scope,
        Object metadata,
        String search) {

    public static BatchQuery all() {
        return new BatchQuery(null, null, null, null, null, null, null, null);
    }

    public BatchQuery withName(String value) {
        return new BatchQuery(value, kind, status, createdAfter, createdBefore, scope, metadata, search);
    }

    public BatchQuery withKind(String value) {
        return new BatchQuery(name, value, status, createdAfter, createdBefore, scope, metadata, search);
    }

    public BatchQuery withStatus(TaskStatus value) {
        return new BatchQuery(name, kind, value, createdAfter, createdBefore, scope, metadata, search);
    }

    public BatchQuery createdBetween(Instant after, Instant before) {
        return new BatchQuery(name, kind, status, after, before, scope, metadata, search);
    }

    /** Exact batch scope. */
    public BatchQuery withScope(String value) {
        return new BatchQuery(name, kind, status, createdAfter, createdBefore, value, metadata, search);
    }

    /** Batch metadata JSON containment. */
    public BatchQuery withMetadata(Object value) {
        return new BatchQuery(name, kind, status, createdAfter, createdBefore, scope, value, search);
    }

    /** Substring across batch scope and metadata text. */
    public BatchQuery withSearch(String value) {
        return new BatchQuery(name, kind, status, createdAfter, createdBefore, scope, metadata, value);
    }
}
