package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Outcome an End action is attached to. */
public enum TriggerCondition {
    @JsonProperty("Success") SUCCESS,
    @JsonProperty("Failure") FAILURE
}
