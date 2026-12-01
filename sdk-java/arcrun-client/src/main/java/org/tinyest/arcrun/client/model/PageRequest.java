package org.tinyest.arcrun.client.model;

/**
 * Zero-based page of a listing. The server clamps {@code size} to its configured maximum
 * ({@code PAGINATION_MAX}, 100 by default).
 */
public record PageRequest(int page, int size) {

    public static final int DEFAULT_SIZE = 50;

    public PageRequest {
        if (page < 0) {
            throw new IllegalArgumentException("page must be >= 0");
        }
        if (size < 1) {
            throw new IllegalArgumentException("size must be >= 1");
        }
    }

    public static PageRequest of(int page, int size) {
        return new PageRequest(page, size);
    }

    public static PageRequest first() {
        return new PageRequest(0, DEFAULT_SIZE);
    }

    public static PageRequest first(int size) {
        return new PageRequest(0, size);
    }

    public PageRequest next() {
        return new PageRequest(page + 1, size);
    }
}
