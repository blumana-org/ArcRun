package org.tinyest.arcrun.it;

import jakarta.enterprise.context.ApplicationScoped;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.tinyest.arcrun.quarkus.OnArcRunEvent;
import org.tinyest.arcrun.worker.ArcRunEvent;

@ApplicationScoped
public class EventSink {

    private final List<ArcRunEvent> events = new CopyOnWriteArrayList<>();

    @OnArcRunEvent("audit")
    void record(ArcRunEvent event) {
        events.add(event);
    }

    public List<ArcRunEvent> events() {
        return events;
    }
}
