package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;

/** Admits a task when the reserved remaining work under the matcher key is below the threshold. */
public record CapacityRule(@JsonProperty("max_capacity") int maxCapacity, Matcher matcher)
        implements Rule {

    public CapacityRule {
        Objects.requireNonNull(matcher, "matcher");
    }
}
