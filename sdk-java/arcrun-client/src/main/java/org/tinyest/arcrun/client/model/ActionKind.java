package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Kind of action. ArcRun currently only supports webhooks. */
public enum ActionKind {
    @JsonProperty("Webhook") WEBHOOK
}
