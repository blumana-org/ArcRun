package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Task lifecycle state, as reported by ArcRun. */
public enum TaskStatus {
    @JsonProperty("Waiting") WAITING,
    @JsonProperty("Pending") PENDING,
    @JsonProperty("Claimed") CLAIMED,
    @JsonProperty("AwaitingStartAck") AWAITING_START_ACK,
    @JsonProperty("Running") RUNNING,
    @JsonProperty("Failure") FAILURE,
    @JsonProperty("Success") SUCCESS,
    @JsonProperty("Paused") PAUSED,
    @JsonProperty("Canceled") CANCELED;

    /** Success, Failure and Canceled are terminal: ArcRun never moves a task out of them. */
    public boolean isTerminal() {
        return this == SUCCESS || this == FAILURE || this == CANCELED;
    }

    /** The exact name used on the wire and in query parameters. */
    public String wireName() {
        return switch (this) {
            case WAITING -> "Waiting";
            case PENDING -> "Pending";
            case CLAIMED -> "Claimed";
            case AWAITING_START_ACK -> "AwaitingStartAck";
            case RUNNING -> "Running";
            case FAILURE -> "Failure";
            case SUCCESS -> "Success";
            case PAUSED -> "Paused";
            case CANCELED -> "Canceled";
        };
    }
}
