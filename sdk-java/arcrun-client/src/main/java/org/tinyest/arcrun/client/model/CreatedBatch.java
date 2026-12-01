package org.tinyest.arcrun.client.model;

import java.util.List;
import java.util.UUID;

/**
 * Result of a batch creation.
 *
 * @param batchId from the {@code X-Batch-ID} header, also present when every task was deduplicated
 * @param tasks created tasks; empty when every task was skipped by deduplication (HTTP 204)
 */
public record CreatedBatch(UUID batchId, List<TaskSummary> tasks) {

    public CreatedBatch {
        tasks = List.copyOf(tasks);
    }

    public boolean allDeduplicated() {
        return tasks.isEmpty();
    }
}
