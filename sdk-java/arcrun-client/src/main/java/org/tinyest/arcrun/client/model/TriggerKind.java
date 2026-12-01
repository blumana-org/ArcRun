package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Lifecycle event an action is attached to. */
public enum TriggerKind {
    @JsonProperty("Start") START,
    @JsonProperty("End") END,
    @JsonProperty("Cancel") CANCEL,
    @JsonProperty("BatchComplete") BATCH_COMPLETE
}
