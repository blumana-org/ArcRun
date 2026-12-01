package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** HTTP method ArcRun uses when calling a webhook. */
public enum HttpVerb {
    @JsonProperty("Get") GET,
    @JsonProperty("Post") POST,
    @JsonProperty("Put") PUT,
    @JsonProperty("Patch") PATCH,
    @JsonProperty("Delete") DELETE
}
