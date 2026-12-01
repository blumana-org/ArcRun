package org.tinyest.arcrun.client;

/** Base class of every exception thrown by the ArcRun SDK. Unchecked. */
public class ArcRunException extends RuntimeException {

    public ArcRunException(String message) {
        super(message);
    }

    public ArcRunException(String message, Throwable cause) {
        super(message, cause);
    }
}
