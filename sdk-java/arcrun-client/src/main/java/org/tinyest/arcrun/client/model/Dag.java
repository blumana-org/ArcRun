package org.tinyest.arcrun.client.model;

import java.util.List;

/** Graph of a batch from {@code GET /dag/{id}}. */
public record Dag(List<TaskSummary> tasks, List<DagLink> links) {

    public Dag {
        tasks = tasks == null ? List.of() : List.copyOf(tasks);
        links = links == null ? List.of() : List.copyOf(links);
    }
}
