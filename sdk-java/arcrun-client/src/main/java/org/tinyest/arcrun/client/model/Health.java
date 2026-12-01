package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Liveness report from {@code GET /health}. */
public record Health(
        String status,
        String database,
        @JsonProperty("pool_size") int poolSize,
        @JsonProperty("pool_idle") int poolIdle) {

    public boolean isOk() {
        return "ok".equals(status);
    }
}
