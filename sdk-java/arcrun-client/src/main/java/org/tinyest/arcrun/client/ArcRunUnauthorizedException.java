package org.tinyest.arcrun.client;

/** HTTP 401: the bearer token is missing or wrong. */
public class ArcRunUnauthorizedException extends ArcRunApiException {

    public ArcRunUnauthorizedException(String responseBody) {
        super(401, "missing or invalid bearer token", responseBody);
    }
}
