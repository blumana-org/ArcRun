package org.tinyest.arcrun.quarkus.runtime;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.context.Context;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.net.http.HttpRequest;
import org.tinyest.arcrun.client.RequestCustomizer;

/** Propagates the current trace context to ArcRun. Registered only when OpenTelemetry tracing is present. */
@Singleton
public class ArcRunTraceContextCustomizer implements RequestCustomizer {

    @Inject
    OpenTelemetry openTelemetry;

    @Override
    public void customize(HttpRequest.Builder request) {
        openTelemetry.getPropagators().getTextMapPropagator()
                .inject(Context.current(), request, (carrier, key, value) -> carrier.setHeader(key, value));
    }
}
