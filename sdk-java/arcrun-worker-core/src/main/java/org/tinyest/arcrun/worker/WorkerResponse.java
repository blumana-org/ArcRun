package org.tinyest.arcrun.worker;

import java.nio.charset.StandardCharsets;

/** Response an adapter must write back to ArcRun. {@code body} is JSON when {@link #hasBody()}. */
public record WorkerResponse(int status, byte[] body) {

    public WorkerResponse {
        body = body == null ? new byte[0] : body;
    }

    static WorkerResponse of(int status) {
        return new WorkerResponse(status, null);
    }

    static WorkerResponse json(int status, String json) {
        return new WorkerResponse(status, json.getBytes(StandardCharsets.UTF_8));
    }

    public boolean hasBody() {
        return body.length > 0;
    }

    public String contentType() {
        return "application/json";
    }
}
