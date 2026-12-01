package org.tinyest.arcrun.client;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * HTTP 400: invalid input, or (pause, resume, cancel) a task in a state that does not allow the
 * operation.
 */
public class ArcRunBadRequestException extends ArcRunApiException {

    private final List<String> details;
    private final UUID batchId;

    public ArcRunBadRequestException(String message, List<String> details, UUID batchId, String responseBody) {
        super(400, details.isEmpty() ? message : message + " " + details, responseBody);
        this.details = List.copyOf(details);
        this.batchId = batchId;
    }

    /** Validation messages when the server sent them, otherwise empty. */
    public List<String> details() {
        return details;
    }

    /** Batch id the server reserved for a rejected {@code POST /task}, when present. */
    public Optional<UUID> batchId() {
        return Optional.ofNullable(batchId);
    }
}
