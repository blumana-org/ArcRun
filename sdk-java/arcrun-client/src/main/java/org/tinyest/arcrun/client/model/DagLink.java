package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;

/** Dependency edge between two tasks of a batch. */
public record DagLink(
        @JsonProperty("parent_id") UUID parentId,
        @JsonProperty("child_id") UUID childId,
        @JsonProperty("requires_success") boolean requiresSuccess) {
}
