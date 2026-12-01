package org.tinyest.arcrun.quarkus.deployment;

import io.quarkus.deployment.IsDevServicesSupportedByLaunchMode;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.DevServicesResultBuildItem;
import io.quarkus.deployment.builditem.DockerStatusBuildItem;
import io.quarkus.deployment.builditem.LaunchModeBuildItem;
import io.quarkus.deployment.dev.devservices.DevServicesConfig;
import java.util.HashMap;
import java.util.Map;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.logging.Logger;
import org.tinyest.arcrun.quarkus.runtime.ArcRunBuildTimeConfig;

/** Starts PostgreSQL + ArcRun for dev and test mode when {@code arcrun.url} is not configured. */
class ArcRunDevServicesProcessor {

    private static final Logger LOG = Logger.getLogger(ArcRunDevServicesProcessor.class);

    /** Equality drives container reuse across dev-mode restarts. */
    record ServiceConfig(String image, String postgresImage, String token, Integer hostPort) {
    }

    @BuildStep(onlyIf = {IsDevServicesSupportedByLaunchMode.class, DevServicesConfig.Enabled.class})
    void startArcRun(ArcRunBuildTimeConfig config, DockerStatusBuildItem docker, LaunchModeBuildItem launchMode,
            BuildProducer<DevServicesResultBuildItem> devServices) {
        ArcRunBuildTimeConfig.DevServices ds = config.devservices();
        if (!ds.enabled().orElse(true)) {
            return;
        }
        Config cfg = ConfigProvider.getConfig();
        if (cfg.getOptionalValue("arcrun.url", String.class).isPresent()) {
            LOG.debug("arcrun.url is set; ArcRun Dev Services not started");
            return;
        }
        if (!docker.isContainerRuntimeAvailable()) {
            LOG.warn("Docker is not available: ArcRun Dev Services not started; set arcrun.url");
            return;
        }
        String token = cfg.getOptionalValue("arcrun.token", String.class).orElse(null);
        Map<String, String> staticConfig = new HashMap<>();
        Integer hostPort = null;
        if (cfg.getOptionalValue("arcrun.worker.public-url", String.class).isEmpty()) {
            hostPort = launchMode.isTest()
                    ? cfg.getOptionalValue("quarkus.http.test-port", Integer.class).orElse(8081)
                    : cfg.getOptionalValue("quarkus.http.port", Integer.class).orElse(8080);
            if (hostPort == 0) {
                LOG.warn("random HTTP port: ArcRun Dev Services cannot forward it; set arcrun.worker.public-url");
                hostPort = null;
            } else {
                staticConfig.put("arcrun.worker.public-url", "http://" + ArcRunContainers.HOST_ALIAS + ":" + hostPort);
            }
        }
        ServiceConfig service = new ServiceConfig(ds.imageName(), ds.postgresImageName(), token, hostPort);

        devServices.produce(DevServicesResultBuildItem.<ArcRunContainers> owned()
                .feature(ArcRunProcessor.FEATURE)
                .serviceName("arcrun")
                .description("ArcRun (" + ds.imageName() + ") with PostgreSQL")
                .serviceConfig(service)
                .startable(() -> new ArcRunContainers(service.image(), service.postgresImage(), service.token(),
                        service.hostPort()))
                .configProvider(Map.of("arcrun.url", ArcRunContainers::getConnectionInfo))
                .config(staticConfig)
                .build());
    }
}
