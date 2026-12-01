package org.tinyest.arcrun.quarkus.runtime;

import java.util.List;

/** Handler descriptors discovered at build time ({@code kind \t class \t method}). */
public final class ArcRunRegistry {

    private static volatile List<String> tasks = List.of();
    private static volatile List<String> events = List.of();

    private ArcRunRegistry() {
    }

    static void set(List<String> taskDescriptors, List<String> eventDescriptors) {
        tasks = List.copyOf(taskDescriptors);
        events = List.copyOf(eventDescriptors);
    }

    static List<String> tasks() {
        return tasks;
    }

    static List<String> events() {
        return events;
    }
}
