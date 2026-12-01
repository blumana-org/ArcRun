package org.tinyest.arcrun.quarkus.runtime;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import java.util.Optional;

/** ArcRun build-time configuration. */
@ConfigMapping(prefix = "arcrun")
@ConfigRoot(phase = ConfigPhase.BUILD_TIME)
public interface ArcRunBuildTimeConfig {

    /** Readiness check (requires quarkus-smallrye-health). */
    Health health();

    /** Dev Services: start PostgreSQL + ArcRun containers in dev and test mode when {@code arcrun.url} is unset. */
    DevServices devservices();

    interface Health {

        /** Register an ArcRun readiness check calling {@code GET /ready}. */
        @WithDefault("true")
        boolean enabled();
    }

    interface DevServices {

        /** Enable Dev Services (defaults to on when Docker is available and {@code arcrun.url} is unset). */
        Optional<Boolean> enabled();

        /** ArcRun image. */
        @WithDefault("plawn/arcrun:master")
        String imageName();

        /** PostgreSQL image used by the ArcRun container. */
        @WithDefault("postgres:18-alpine")
        String postgresImageName();
    }
}
