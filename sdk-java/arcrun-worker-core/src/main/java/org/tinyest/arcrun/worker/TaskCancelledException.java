package org.tinyest.arcrun.worker;

import java.util.UUID;

/** Thrown by {@link TaskContext#throwIfCancelled()} once ArcRun has canceled the task. */
public class TaskCancelledException extends RuntimeException {

    private final UUID taskId;

    public TaskCancelledException(UUID taskId) {
        super("Task " + taskId + " was canceled");
        this.taskId = taskId;
    }

    public UUID taskId() {
        return taskId;
    }
}
