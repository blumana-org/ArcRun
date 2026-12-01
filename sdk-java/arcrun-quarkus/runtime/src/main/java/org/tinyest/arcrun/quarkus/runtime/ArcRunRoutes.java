package org.tinyest.arcrun.quarkus.runtime;

import io.vertx.core.MultiMap;
import io.vertx.core.buffer.Buffer;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Singleton;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.tinyest.arcrun.worker.ArcRunWorker;
import org.tinyest.arcrun.worker.WorkerRequest;
import org.tinyest.arcrun.worker.WorkerResponse;

/** Mounts the worker on the main Vert.x router. Dispatch runs on a worker thread (listeners may block). */
@Singleton
public class ArcRunRoutes {

    void register(@Observes Router router, ArcRunConfig config, Instance<ArcRunWorker> worker) {
        if (!config.worker().enabled()) {
            return;
        }
        ArcRunWorker w = worker.get();
        router.route(w.basePath() + "/*")
                .handler(BodyHandler.create().setBodyLimit(config.worker().maxBodySize()))
                .blockingHandler(ctx -> serve(w, ctx), false);
    }

    private static void serve(ArcRunWorker worker, RoutingContext ctx) {
        Map<String, List<String>> headers = new HashMap<>();
        MultiMap source = ctx.request().headers();
        for (String name : source.names()) {
            headers.put(name, source.getAll(name));
        }
        Buffer body = ctx.body() == null ? null : ctx.body().buffer();
        WorkerResponse response = worker.handle(new WorkerRequest(ctx.request().method().name(),
                ctx.request().path(), ctx.request().query(), headers, body == null ? null : body.getBytes()));
        ctx.response().setStatusCode(response.status());
        if (response.hasBody()) {
            ctx.response().putHeader("Content-Type", response.contentType()).end(Buffer.buffer(response.body()));
        } else {
            ctx.response().end();
        }
    }
}
