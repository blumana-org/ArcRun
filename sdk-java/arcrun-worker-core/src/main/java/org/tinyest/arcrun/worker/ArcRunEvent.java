package org.tinyest.arcrun.worker;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.tinyest.arcrun.client.model.TaskStatus;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * An {@code end}, {@code cancel} or {@code batch_complete} notification delivered by ArcRun.
 *
 * @param name           event route name ({@code {basePath}/events/{name}})
 * @param trigger        {@code end}, {@code cancel} or {@code batch_complete}
 * @param idempotencyKey stable event key, e.g. {@code <task_id>:end:success}
 * @param taskId         task UUID; {@code null} for batch-complete events
 * @param status         final task status; {@code null} for batch-complete events
 * @param endedAt        task end time; {@code null} for batch-complete events
 * @param batchId        batch UUID; batch-complete events only
 * @param counts         tasks per terminal state ({@code success}, {@code failure}, {@code canceled}); batch-complete only
 * @param completedAt    batch completion time; batch-complete only
 * @param body           full request body, including your custom fields and the {@code arcrun} object
 */
public record ArcRunEvent(
        String name,
        String trigger,
        String idempotencyKey,
        UUID taskId,
        TaskStatus status,
        Instant endedAt,
        UUID batchId,
        Map<String, Long> counts,
        Instant completedAt,
        JsonNode body,
        JsonMapper mapper) {

    public boolean isBatchComplete() {
        return "batch_complete".equals(trigger);
    }

    public boolean isCancel() {
        return "cancel".equals(trigger);
    }

    public boolean isEnd() {
        return "end".equals(trigger);
    }

    public Optional<UUID> task() {
        return Optional.ofNullable(taskId);
    }

    /** Binds the body (custom fields set on the webhook, plus {@code arcrun}) to {@code type}. */
    public <T> T bodyAs(Class<T> type) {
        return mapper.treeToValue(body, type);
    }
}
