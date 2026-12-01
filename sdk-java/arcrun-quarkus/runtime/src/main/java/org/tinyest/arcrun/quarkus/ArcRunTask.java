package org.tinyest.arcrun.quarkus;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a bean method as the handler for an ArcRun task kind. Supported signatures:
 * {@code (TaskContext)}, {@code (TaskContext, T body)} and {@code (T body)}, where {@code T} is bound from the
 * {@code on_start} webhook body with Jackson.
 *
 * <p>Returning normally reports Success, throwing reports Failure with the exception message. Point tasks at the
 * handler with {@code ArcRunWebhooks.start(kind)}. The declaring class becomes a {@code @Singleton} bean when it
 * declares no scope.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface ArcRunTask {

    /** Task kind routed to this method ({@code {base-path}/start/{kind}}). */
    String value();
}
