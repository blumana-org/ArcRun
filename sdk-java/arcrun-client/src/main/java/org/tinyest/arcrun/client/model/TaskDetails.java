package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/** Full task view from {@code GET /task/{id}}. Archived tasks have no actions. */
public record TaskDetails(
        UUID id,
        String name,
        String kind,
        TaskStatus status,
        int timeout,
        @JsonProperty("require_start_ack") boolean requireStartAck,
        List<Rule> rules,
        JsonNode metadata,
        List<RegisteredAction> actions,
        @JsonProperty("created_at") Instant createdAt,
        @JsonProperty("started_at") Instant startedAt,
        @JsonProperty("ended_at") Instant endedAt,
        @JsonProperty("last_updated") Instant lastUpdated,
        int success,
        int failures,
        @JsonProperty("expected_count") Integer expectedCount,
        @JsonProperty("failure_reason") String failureReason,
        @JsonProperty("batch_id") UUID batchId,
        @JsonProperty("dead_end_barrier") boolean deadEndBarrier,
        int priority) {

    public TaskDetails {
        rules = rules == null ? List.of() : List.copyOf(rules);
        actions = actions == null ? List.of() : List.copyOf(actions);
    }
}
