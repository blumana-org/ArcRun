package org.tinyest.arcrun.client.model;

import java.util.Objects;

/** Wire envelope of an action: {@code {"kind":"Webhook","params":{...}}}. */
public record Action(ActionKind kind, Webhook params) {

    public Action {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(params, "params");
    }

    public static Action webhook(Webhook webhook) {
        return new Action(ActionKind.WEBHOOK, webhook);
    }
}
