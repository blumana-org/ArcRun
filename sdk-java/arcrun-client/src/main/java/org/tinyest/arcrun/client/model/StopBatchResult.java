package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;

/** Result of {@code DELETE /batch/{id}}: how many tasks were canceled from each state. */
public record StopBatchResult(
        @JsonProperty("batch_id") UUID batchId,
        @JsonProperty("canceled_waiting") long canceledWaiting,
        @JsonProperty("canceled_pending") long canceledPending,
        @JsonProperty("canceled_claimed") long canceledClaimed,
        @JsonProperty("canceled_awaiting_start_ack") long canceledAwaitingStartAck,
        @JsonProperty("canceled_running") long canceledRunning,
        @JsonProperty("canceled_paused") long canceledPaused,
        @JsonProperty("already_terminal") long alreadyTerminal) {

    public long totalCanceled() {
        return canceledWaiting + canceledPending + canceledClaimed + canceledAwaitingStartAck
                + canceledRunning + canceledPaused;
    }
}
