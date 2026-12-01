package org.tinyest.arcrun.quarkus;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a bean method {@code (ArcRunEvent)} as the listener for notifications sent to
 * {@code ArcRunWebhooks.event(name)} (on_success / on_failure / on_cancel / on_batch_complete). It runs on a worker
 * thread within ArcRun's 10-second delivery timeout; throwing makes ArcRun retry. Deliveries are deduplicated by
 * {@code Idempotency-Key} with the configured {@code IdempotencyStore}.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface OnArcRunEvent {

    String value();
}
