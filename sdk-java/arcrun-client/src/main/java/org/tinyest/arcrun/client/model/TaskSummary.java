package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

/** Lightweight task view returned by creation, listings and DAGs. */
public record TaskSummary(
        UUID id,
        String name,
        String kind,
        TaskStatus status,
        @JsonProperty("created_at") Instant createdAt,
        @JsonProperty("started_at") Instant startedAt,
        @JsonProperty("ended_at") Instant endedAt,
        int success,
        int failures,
        @JsonProperty("expected_count") Integer expectedCount,
        @JsonProperty("batch_id") UUID batchId,
        @JsonProperty("dead_end_barrier") boolean deadEndBarrier,
        int priority) {
}
