package org.tinyest.arcrun.client;

/** The request did not get an HTTP response (connection, timeout, interruption). */
public class ArcRunTransportException extends ArcRunException {

    public ArcRunTransportException(String message, Throwable cause) {
        super(message, cause);
    }
}
