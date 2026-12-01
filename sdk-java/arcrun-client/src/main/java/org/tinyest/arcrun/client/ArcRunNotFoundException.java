package org.tinyest.arcrun.client;

/** HTTP 404: unknown, archived or purged task or batch. */
public class ArcRunNotFoundException extends ArcRunApiException {

    public ArcRunNotFoundException(String message, String responseBody) {
        super(404, message, responseBody);
    }
}
