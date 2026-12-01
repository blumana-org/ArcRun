package org.tinyest.arcrun.client.model;

import tools.jackson.databind.JsonNode;

/** An action stored on a task, with the event it fires on. */
public record RegisteredAction(ActionKind kind, TriggerKind trigger, JsonNode params) {
}
