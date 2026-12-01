package org.tinyest.arcrun.client;

/** ArcRun answered with an unexpected HTTP status. Subclasses cover the statuses the API documents. */
public class ArcRunApiException extends ArcRunException {

    private final int statusCode;
    private final String responseBody;

    public ArcRunApiException(int statusCode, String message, String responseBody) {
        super("ArcRun returned HTTP " + statusCode + ": " + message);
        this.statusCode = statusCode;
        this.responseBody = responseBody;
    }

    public int statusCode() {
        return statusCode;
    }

    /** Raw response body, possibly empty. */
    public String responseBody() {
        return responseBody;
    }
}
