package org.tinyest.arcrun.quarkus.runtime;

import io.quarkus.runtime.annotations.Recorder;
import java.util.List;

@Recorder
public class ArcRunRecorder {

    public void register(List<String> tasks, List<String> events) {
        ArcRunRegistry.set(tasks, events);
    }
}
