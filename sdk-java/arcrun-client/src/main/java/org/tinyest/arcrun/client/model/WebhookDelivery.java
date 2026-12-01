package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

/** A webhook delivery record from {@code GET /webhook-deliveries}. */
public record WebhookDelivery(
        UUID id,
        @JsonProperty("task_id") UUID taskId,
        @JsonProperty("batch_id") UUID batchId,
        TriggerKind trigger,
        TriggerCondition condition,
        @JsonProperty("idempotency_key") String idempotencyKey,
        DeliveryStatus status,
        int attempts,
        @JsonProperty("last_error") String lastError,
        @JsonProperty("next_attempt_at") Instant nextAttemptAt,
        @JsonProperty("created_at") Instant createdAt,
        @JsonProperty("updated_at") Instant updatedAt) {
}
