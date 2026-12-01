package org.tinyest.arcrun.client.model;

import java.util.List;
import java.util.Objects;

/**
 * Selects tasks for rules and deduplication: same {@code kind}, in {@code status}, with equal
 * values for every metadata key in {@code fields}.
 */
public record Matcher(TaskStatus status, String kind, List<String> fields) {

    public Matcher {
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(kind, "kind");
        fields = fields == null ? List.of() : List.copyOf(fields);
    }

    public static Matcher of(TaskStatus status, String kind, String... fields) {
        return new Matcher(status, kind, List.of(fields));
    }

    /** Matcher on Running tasks, the usual form for concurrency and capacity rules. */
    public static Matcher running(String kind, String... fields) {
        return of(TaskStatus.RUNNING, kind, fields);
    }
}
