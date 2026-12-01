package org.tinyest.arcrun.worker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

class InMemoryIdempotencyStoreTest {

    static final class MutableClock extends Clock {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    @Test
    void deduplicatesWithinTtlAndForgetsAfter() {
        MutableClock clock = new MutableClock();
        var store = new InMemoryIdempotencyStore(10, Duration.ofMinutes(1), clock);
        assertTrue(store.markIfAbsent("a"));
        assertFalse(store.markIfAbsent("a"));
        clock.now = clock.now.plusSeconds(61);
        assertTrue(store.markIfAbsent("a"));
        store.release("a");
        assertTrue(store.markIfAbsent("a"));
    }

    @Test
    void boundedSize() {
        var store = new InMemoryIdempotencyStore(3, Duration.ofHours(1), new MutableClock());
        for (int i = 0; i < 10; i++) {
            store.markIfAbsent("k" + i);
        }
        assertEquals(3, store.size());
        assertTrue(store.markIfAbsent("k0"), "oldest keys are evicted");
    }
}
