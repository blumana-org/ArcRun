package org.tinyest.arcrun.worker;

/**
 * Remembers ArcRun event keys ({@code Idempotency-Key}) already accepted by this worker.
 *
 * <p>ArcRun delivers at least once. The default {@link InMemoryIdempotencyStore} only deduplicates within one
 * process; plug a shared implementation (database, Redis) when several replicas receive webhooks.
 */
public interface IdempotencyStore {

    /** Records {@code key}; returns {@code false} if it was already recorded (the event is a duplicate). */
    boolean markIfAbsent(String key);

    /** Forgets {@code key} so a redelivery is processed again (used when processing failed). */
    void release(String key);
}
