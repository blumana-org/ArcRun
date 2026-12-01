package org.tinyest.arcrun.quarkus.runtime;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.Readiness;
import org.tinyest.arcrun.client.ArcRunClient;

/** Readiness: ArcRun answers {@code GET /ready} with 200. Registered only with quarkus-smallrye-health. */
@Readiness
@Singleton
public class ArcRunReadinessCheck implements HealthCheck {

    @Inject
    ArcRunClient client;

    @Override
    public HealthCheckResponse call() {
        var builder = HealthCheckResponse.named("ArcRun").withData("url", client.baseUrl().toString());
        try {
            return builder.status(client.isReady()).build();
        } catch (RuntimeException e) {
            return builder.down().withData("error", String.valueOf(e.getMessage())).build();
        }
    }
}
