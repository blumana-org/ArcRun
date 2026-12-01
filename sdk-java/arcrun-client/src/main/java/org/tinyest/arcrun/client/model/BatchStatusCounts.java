package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Number of tasks per state in a batch. */
public record BatchStatusCounts(
        long waiting,
        long pending,
        long claimed,
        @JsonProperty("awaiting_start_ack") long awaitingStartAck,
        long running,
        long success,
        long failure,
        long paused,
        long canceled) {

    public long terminal() {
        return success + failure + canceled;
    }

    public long total() {
        return waiting + pending + claimed + awaitingStartAck + running + paused + terminal();
    }
}
