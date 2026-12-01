package org.tinyest.arcrun.worker;

import java.time.Clock;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** Bounded, process-local {@link IdempotencyStore}: LRU eviction plus a time-to-live per key. */
public final class InMemoryIdempotencyStore implements IdempotencyStore {

    private final int maxEntries;
    private final long ttlMillis;
    private final Clock clock;
    private final LinkedHashMap<String, Long> entries = new LinkedHashMap<>(16, 0.75f, true);

    public InMemoryIdempotencyStore() {
        this(100_000, Duration.ofHours(24));
    }

    public InMemoryIdempotencyStore(int maxEntries, Duration ttl) {
        this(maxEntries, ttl, Clock.systemUTC());
    }

    InMemoryIdempotencyStore(int maxEntries, Duration ttl, Clock clock) {
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be positive");
        }
        this.maxEntries = maxEntries;
        this.ttlMillis = ttl.toMillis();
        this.clock = clock;
    }

    @Override
    public synchronized boolean markIfAbsent(String key) {
        Objects.requireNonNull(key, "key");
        long now = clock.millis();
        Long previous = entries.get(key);
        if (previous != null && now - previous < ttlMillis) {
            return false;
        }
        entries.put(key, now);
        evict(now);
        return true;
    }

    @Override
    public synchronized void release(String key) {
        entries.remove(key);
    }

    synchronized int size() {
        return entries.size();
    }

    private void evict(long now) {
        Iterator<Map.Entry<String, Long>> it = entries.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, Long> e = it.next();
            if (entries.size() > maxEntries || now - e.getValue() >= ttlMillis) {
                it.remove();
            } else {
                break;
            }
        }
    }
}
