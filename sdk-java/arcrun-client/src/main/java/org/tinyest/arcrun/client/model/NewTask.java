package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * A task to create, as part of a {@link BatchRequest}. Build it with {@link #builder}.
 *
 * <p>{@code id} is a local identifier, unique within the request, used only to declare
 * dependencies; ArcRun assigns the task's UUID.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record NewTask(
        String id,
        String name,
        String kind,
        @JsonProperty("on_start") Action onStart,
        @JsonProperty("require_start_ack") Boolean requireStartAck,
        Integer timeout,
        Object metadata,
        List<Dependency> dependencies,
        @JsonProperty("on_success") List<Action> onSuccess,
        @JsonProperty("on_failure") List<Action> onFailure,
        @JsonProperty("expected_count") Integer expectedCount,
        List<Rule> rules,
        @JsonProperty("dedupe_strategy") List<Matcher> dedupeStrategy,
        Integer priority,
        @JsonProperty("dead_end_barrier") Boolean deadEndBarrier) {

    public NewTask {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(onStart, "onStart");
        dependencies = copyOrNull(dependencies);
        onSuccess = copyOrNull(onSuccess);
        onFailure = copyOrNull(onFailure);
        rules = copyOrNull(rules);
        dedupeStrategy = copyOrNull(dedupeStrategy);
    }

    private static <T> List<T> copyOrNull(List<T> list) {
        return list == null || list.isEmpty() ? null : List.copyOf(list);
    }

    /**
     * Starts a task definition.
     *
     * @param id local identifier, unique in the batch
     * @param name display name (max 255 bytes)
     * @param kind task category (max 100 bytes), used by rules, dedupe and filters
     */
    public static Builder builder(String id, String name, String kind) {
        return new Builder(id, name, kind);
    }

    public static final class Builder {
        private final String id;
        private final String name;
        private final String kind;
        private Action onStart;
        private Boolean requireStartAck;
        private Integer timeout;
        private Object metadata;
        private final List<Dependency> dependencies = new ArrayList<>();
        private final List<Action> onSuccess = new ArrayList<>();
        private final List<Action> onFailure = new ArrayList<>();
        private Integer expectedCount;
        private final List<Rule> rules = new ArrayList<>();
        private final List<Matcher> dedupe = new ArrayList<>();
        private Integer priority;
        private Boolean deadEndBarrier;

        private Builder(String id, String name, String kind) {
            this.id = id;
            this.name = name;
            this.kind = kind;
        }

        /** Webhook ArcRun calls when it claims the task. Required. */
        public Builder onStart(Webhook webhook) {
            this.onStart = Action.webhook(webhook);
            return this;
        }

        /** Overrides the batch-level start acknowledgment setting for this task. */
        public Builder requireStartAck(boolean required) {
            this.requireStartAck = required;
            return this;
        }

        /** ACK wait and inactivity timeout while Running, 1 to 86400 seconds (server default 60). */
        public Builder timeout(Duration timeout) {
            long seconds = timeout.toSeconds();
            if (seconds < 1 || seconds > 86_400) {
                throw new IllegalArgumentException("timeout must be between 1s and 86400s: " + timeout);
            }
            this.timeout = (int) seconds;
            return this;
        }

        public Builder timeoutSeconds(int seconds) {
            return timeout(Duration.ofSeconds(seconds));
        }

        /** JSON metadata (max 64 KiB), matched by rules, dedupe and the {@code metadata} filter. */
        public Builder metadata(Object metadata) {
            this.metadata = metadata;
            return this;
        }

        /** Runs after {@code localId}, and fails if it fails or is canceled. */
        public Builder dependsOn(String localId) {
            return dependsOn(localId, true);
        }

        /** Runs after {@code localId} finishes, whatever its outcome. */
        public Builder runsAfter(String localId) {
            return dependsOn(localId, false);
        }

        public Builder dependsOn(String localId, boolean requiresSuccess) {
            this.dependencies.add(new Dependency(localId, requiresSuccess));
            return this;
        }

        public Builder onSuccess(Webhook webhook) {
            this.onSuccess.add(Action.webhook(webhook));
            return this;
        }

        public Builder onFailure(Webhook webhook) {
            this.onFailure.add(Action.webhook(webhook));
            return this;
        }

        /** Number of items the task expects to process. Required by Capacity rules. */
        public Builder expectedCount(int expectedCount) {
            if (expectedCount < 0) {
                throw new IllegalArgumentException("expectedCount must be >= 0");
            }
            this.expectedCount = expectedCount;
            return this;
        }

        public Builder rule(Rule rule) {
            this.rules.add(Objects.requireNonNull(rule, "rule"));
            return this;
        }

        /** Skips creating this task if a task matching {@code matcher} already exists. */
        public Builder dedupe(Matcher matcher) {
            this.dedupe.add(Objects.requireNonNull(matcher, "matcher"));
            return this;
        }

        /** Claim priority, -1000 to 1000 (server default 0). Higher runs first. */
        public Builder priority(int priority) {
            if (priority < -1000 || priority > 1000) {
                throw new IllegalArgumentException("priority must be between -1000 and 1000");
            }
            this.priority = priority;
            return this;
        }

        /** Stops upward dead-end cancellation at this task. */
        public Builder deadEndBarrier(boolean barrier) {
            this.deadEndBarrier = barrier;
            return this;
        }

        public NewTask build() {
            if (onStart == null) {
                throw new IllegalStateException("task '" + id + "' has no onStart webhook");
            }
            return new NewTask(id, name, kind, onStart, requireStartAck, timeout, metadata,
                    dependencies, onSuccess, onFailure, expectedCount, rules, dedupe, priority,
                    deadEndBarrier);
        }
    }
}
