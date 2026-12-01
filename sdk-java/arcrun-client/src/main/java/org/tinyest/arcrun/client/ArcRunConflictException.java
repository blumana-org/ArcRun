package org.tinyest.arcrun.client;

import java.util.Optional;
import org.tinyest.arcrun.client.model.TaskStatus;

/**
 * HTTP 409: the task's current state (or its start-ACK policy) prevents the requested transition,
 * for example reporting Success on a task that was canceled or already failed.
 */
public class ArcRunConflictException extends ArcRunApiException {

    private final TaskStatus currentStatus;

    public ArcRunConflictException(String message, TaskStatus currentStatus, String responseBody) {
        super(409, currentStatus == null ? message : message + " (current status: " + currentStatus.wireName() + ")",
                responseBody);
        this.currentStatus = currentStatus;
    }

    public Optional<TaskStatus> currentStatus() {
        return Optional.ofNullable(currentStatus);
    }
}
