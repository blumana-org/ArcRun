package org.tinyest.arcrun.client.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A webhook ArcRun calls on a lifecycle event.
 *
 * <p>{@code headers} authenticate ArcRun to the receiver. {@code body} is any value Jackson can
 * serialize (a {@code Map}, a record, a {@code JsonNode}...). Instances are immutable: the
 * {@code with*} methods return copies.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Webhook(String url, HttpVerb verb, Map<String, String> headers, Object body) {

    public Webhook {
        Objects.requireNonNull(url, "url");
        Objects.requireNonNull(verb, "verb");
        headers = headers == null ? null : Map.copyOf(headers);
    }

    public static Webhook of(HttpVerb verb, String url) {
        return new Webhook(url, verb, null, null);
    }

    public static Webhook get(String url) {
        return of(HttpVerb.GET, url);
    }

    public static Webhook post(String url) {
        return of(HttpVerb.POST, url);
    }

    public static Webhook put(String url) {
        return of(HttpVerb.PUT, url);
    }

    public static Webhook patch(String url) {
        return of(HttpVerb.PATCH, url);
    }

    public static Webhook delete(String url) {
        return of(HttpVerb.DELETE, url);
    }

    public Webhook withHeader(String name, String value) {
        Map<String, String> copy = new LinkedHashMap<>();
        if (headers != null) {
            copy.putAll(headers);
        }
        copy.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
        return new Webhook(url, verb, copy, body);
    }

    public Webhook withHeaders(Map<String, String> extra) {
        Map<String, String> copy = new LinkedHashMap<>();
        if (headers != null) {
            copy.putAll(headers);
        }
        copy.putAll(extra);
        return new Webhook(url, verb, copy, body);
    }

    public Webhook withBody(Object newBody) {
        return new Webhook(url, verb, headers, newBody);
    }

    /** Wraps this webhook in the {@code {"kind":"Webhook","params":...}} action envelope. */
    public Action toAction() {
        return new Action(ActionKind.WEBHOOK, this);
    }
}
