package org.tinyest.arcrun.quarkus.runtime;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import java.time.Duration;
import java.util.Optional;

/** ArcRun runtime configuration. */
@ConfigMapping(prefix = "arcrun")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface ArcRunConfig {

    /** ArcRun base URL, e.g. {@code http://arcrun:8085}. Set automatically by Dev Services. */
    Optional<String> url();

    /** Bearer token, when ArcRun runs with {@code AUTH_TOKEN}. */
    Optional<String> token();

    /** Timeout of each API call. */
    @WithDefault("30s")
    Duration requestTimeout();

    /** TCP connect timeout. */
    @WithDefault("5s")
    Duration connectTimeout();

    /** Webhook receiver for {@code @ArcRunTask} / {@code @OnArcRunEvent} methods. */
    Worker worker();

    interface Worker {

        /** Expose the worker routes. */
        @WithDefault("true")
        boolean enabled();

        /**
         * URL at which ArcRun reaches this application, used to build start, event and cancel webhooks (e.g.
         * {@code http://my-service:8080}). Set by Dev Services to {@code http://host.testcontainers.internal:<port>}.
         */
        Optional<String> publicUrl();

        /** Path under which the worker routes are mounted. */
        @WithDefault("/arcrun")
        String basePath();

        /**
         * Secret ArcRun must send in {@code X-ArcRun-Worker-Secret}; generated webhooks carry it. Strongly
         * recommended outside development.
         */
        Optional<String> sharedSecret();

        /** How often buffered progress counters are sent to ArcRun. */
        @WithDefault("5s")
        Duration progressFlushInterval();

        /** Interrupt the handler thread on cancel, in addition to the cooperative flag. */
        @WithDefault("false")
        boolean interruptOnCancel();

        /** How long shutdown waits for running handlers. */
        @WithDefault("30s")
        Duration shutdownGrace();

        /** Maximum webhook body size. */
        @WithDefault("1048576")
        long maxBodySize();
    }
}
