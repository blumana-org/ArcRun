package org.tinyest.arcrun.quarkus.runtime;

import io.quarkus.arc.DefaultBean;
import io.quarkus.runtime.configuration.ConfigurationException;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.tinyest.arcrun.client.ArcRunClient;
import org.tinyest.arcrun.client.RequestCustomizer;
import org.tinyest.arcrun.worker.ArcRunWebhooks;
import org.tinyest.arcrun.worker.ArcRunWorker;
import org.tinyest.arcrun.worker.IdempotencyStore;
import org.tinyest.arcrun.worker.InMemoryIdempotencyStore;

@Singleton
public class ArcRunProducers {

    @Produces
    @Singleton
    @DefaultBean
    ArcRunClient arcRunClient(ArcRunConfig config, Instance<RequestCustomizer> customizers) {
        String url = config.url().orElseThrow(() -> new ConfigurationException(
                "arcrun.url is not set (and ArcRun Dev Services did not start)", java.util.Set.of("arcrun.url")));
        ArcRunClient.Builder builder = ArcRunClient.builder()
                .baseUrl(url)
                .requestTimeout(config.requestTimeout())
                .connectTimeout(config.connectTimeout())
                .userAgent("arcrun-java-sdk/" + ArcRunClient.VERSION + " quarkus");
        config.token().ifPresent(builder::bearerToken);
        customizers.forEach(builder::requestCustomizer);
        return builder.build();
    }

    @Produces
    @Singleton
    @DefaultBean
    IdempotencyStore arcRunIdempotencyStore() {
        return new InMemoryIdempotencyStore();
    }

    @Produces
    @Singleton
    ArcRunWorker arcRunWorker(ArcRunClient client, ArcRunConfig config, IdempotencyStore store) {
        ArcRunConfig.Worker w = config.worker();
        ArcRunWorker.Builder builder = ArcRunWorker.builder()
                .client(client)
                .publicUrl(w.publicUrl().orElse(null))
                .basePath(w.basePath())
                .sharedSecret(w.sharedSecret().orElse(null))
                .progressFlushInterval(w.progressFlushInterval())
                .interruptOnCancel(w.interruptOnCancel())
                .idempotencyStore(store);
        for (String d : ArcRunRegistry.tasks()) {
            String[] p = d.split("\t");
            builder.handler(p[0], MethodHandlers.task(p[0], p[1], p[2]));
        }
        for (String d : ArcRunRegistry.events()) {
            String[] p = d.split("\t");
            builder.onEvent(p[0], MethodHandlers.event(p[0], p[1], p[2]));
        }
        return builder.build();
    }

    void closeWorker(@Disposes ArcRunWorker worker, ArcRunConfig config) {
        worker.close(config.worker().shutdownGrace());
    }

    @Produces
    @Singleton
    ArcRunWebhooks arcRunWebhooks(ArcRunWorker worker) {
        return worker.webhooks();
    }
}
