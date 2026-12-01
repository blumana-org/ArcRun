package org.tinyest.arcrun.worker;

/** Convenience exception whose message is reported verbatim as the task's {@code failure_reason}. */
public class TaskFailedException extends RuntimeException {

    public TaskFailedException(String reason) {
        super(reason);
    }

    public TaskFailedException(String reason, Throwable cause) {
        super(reason, cause);
    }
}
