package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

/**
 * Batch entry from {@code GET /batches}.
 *
 * @param remaining non-terminal tasks; null when the batch was created without scope, metadata or
 *     completion webhooks
 */
public record BatchSummary(
        @JsonProperty("batch_id") UUID batchId,
        @JsonProperty("total_tasks") long totalTasks,
        @JsonProperty("first_created_at") Instant firstCreatedAt,
        @JsonProperty("latest_updated_at") Instant latestUpdatedAt,
        @JsonProperty("status_counts") BatchStatusCounts statusCounts,
        List<String> kinds,
        String scope,
        JsonNode metadata,
        Integer remaining) {
}
