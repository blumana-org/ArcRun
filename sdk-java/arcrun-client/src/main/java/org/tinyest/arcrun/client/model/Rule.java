package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Admission rule evaluated when ArcRun claims a task. See {@code docs/concepts.md}.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    // The wire name keeps the API's historical spelling.
    @JsonSubTypes.Type(value = ConcurrencyRule.class, name = "Concurency"),
    @JsonSubTypes.Type(value = CapacityRule.class, name = "Capacity")
})
public sealed interface Rule permits ConcurrencyRule, CapacityRule {

    Matcher matcher();

    /** At most {@code max} Running tasks of {@code kind} sharing the same {@code fields} values. */
    static ConcurrencyRule concurrency(int max, String kind, String... fields) {
        return new ConcurrencyRule(max, Matcher.running(kind, fields));
    }

    /**
     * Admits a task while the remaining expected work reserved under the key is below {@code max}.
     * Tasks using it must set {@code expected_count}.
     */
    static CapacityRule capacity(int max, String kind, String... fields) {
        return new CapacityRule(max, Matcher.running(kind, fields));
    }
}
