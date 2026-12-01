package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;

/** Limits concurrent Claimed/Running tasks admitted through the same matcher key. */
public record ConcurrencyRule(@JsonProperty("max_concurency") int maxConcurrency, Matcher matcher)
        implements Rule {

    public ConcurrencyRule {
        Objects.requireNonNull(matcher, "matcher");
    }
}
