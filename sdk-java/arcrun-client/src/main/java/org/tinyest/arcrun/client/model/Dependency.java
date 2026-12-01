package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;

/**
 * Dependency on an earlier task of the same batch, referenced by its local id.
 *
 * @param requiresSuccess when true, the child fails if this parent fails or is canceled
 */
public record Dependency(String id, @JsonProperty("requires_success") boolean requiresSuccess) {

    public Dependency {
        Objects.requireNonNull(id, "id");
    }
}
