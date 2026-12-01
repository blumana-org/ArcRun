package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** State of a webhook delivery record (see {@code GET /webhook-deliveries}). */
public enum DeliveryStatus {
    @JsonProperty("Pending") PENDING,
    @JsonProperty("Success") SUCCESS,
    @JsonProperty("Failure") FAILURE,
    @JsonProperty("Exhausted") EXHAUSTED;

    /** Lower-case value accepted by the {@code status} query filter. */
    public String queryValue() {
        return name().toLowerCase(java.util.Locale.ROOT);
    }
}
