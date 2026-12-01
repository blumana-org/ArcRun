package org.tinyest.arcrun.worker;

/**
 * Executes one ArcRun task.
 *
 * <p>Returning normally reports {@code Success}; throwing reports {@code Failure} with the exception message as
 * {@code failure_reason}. Progress accumulated through {@link TaskContext} is flushed with the final report.
 * Nothing is reported when the task was canceled.
 */
@FunctionalInterface
public interface TaskHandler {

    void handle(TaskContext context) throws Exception;
}
