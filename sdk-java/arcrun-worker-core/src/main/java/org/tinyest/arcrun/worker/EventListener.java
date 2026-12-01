package org.tinyest.arcrun.worker;

/**
 * Receives ArcRun notifications routed by name. It runs on the request thread and should stay well under
 * ArcRun's 10-second webhook timeout. Throwing makes the worker answer 500 so ArcRun retries the delivery.
 */
@FunctionalInterface
public interface EventListener {

    void onEvent(ArcRunEvent event) throws Exception;
}
