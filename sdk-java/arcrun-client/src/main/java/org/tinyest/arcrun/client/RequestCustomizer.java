package org.tinyest.arcrun.client;

import java.net.http.HttpRequest;

/**
 * Hook applied to every outgoing request, after the SDK has set its own headers. Use it to add
 * tracing headers (W3C {@code traceparent}) or custom headers.
 */
@FunctionalInterface
public interface RequestCustomizer {

    void customize(HttpRequest.Builder request);
}
