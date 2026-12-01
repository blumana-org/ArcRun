package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;

/** Result of {@code PATCH /batch/{id}/rules}. */
public record UpdateBatchRulesResult(
        @JsonProperty("batch_id") UUID batchId,
        String kind,
        @JsonProperty("updated_count") long updatedCount) {
}
