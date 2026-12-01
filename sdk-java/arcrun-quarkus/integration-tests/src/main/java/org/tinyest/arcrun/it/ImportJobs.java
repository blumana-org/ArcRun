package org.tinyest.arcrun.it;

import org.tinyest.arcrun.quarkus.ArcRunTask;
import org.tinyest.arcrun.worker.TaskContext;
import org.tinyest.arcrun.worker.TaskFailedException;

/** Sample handlers: no CDI annotation needed, the extension makes the class a singleton bean. */
public class ImportJobs {

    public record ImportRequest(int items, boolean fail) {
    }

    @ArcRunTask("import")
    void importItems(TaskContext ctx, ImportRequest request) throws InterruptedException {
        for (int i = 0; i < request.items(); i++) {
            ctx.throwIfCancelled();
            Thread.sleep(20);
            ctx.succeeded(1);
        }
        if (request.fail()) {
            throw new TaskFailedException("asked to fail after " + request.items() + " items");
        }
    }

    @ArcRunTask("noop")
    void noop(TaskContext ctx) {
    }
}
