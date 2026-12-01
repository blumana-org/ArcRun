package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * Aggregate progress from {@code GET /batch/{id}}. Item totals sum task counters; status counts
 * count tasks.
 *
 * @param totalExpected null when any task lacks an expected count
 */
public record BatchStats(
        @JsonProperty("batch_id") UUID batchId,
        @JsonProperty("total_tasks") long totalTasks,
        @JsonProperty("total_success") long totalSuccess,
        @JsonProperty("total_failures") long totalFailures,
        @JsonProperty("total_expected") Long totalExpected,
        @JsonProperty("status_counts") BatchStatusCounts statusCounts,
        String scope,
        JsonNode metadata) {

    /** True when every task of the batch is Success, Failure or Canceled. */
    public boolean isComplete() {
        return statusCounts.terminal() == totalTasks;
    }
}
