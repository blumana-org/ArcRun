package org.tinyest.arcrun.quarkus.deployment;

import io.quarkus.deployment.builditem.Startable;
import java.time.Duration;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * PostgreSQL + ArcRun on a private network. ArcRun reaches the application through Testcontainers' host port
 * forwarding ({@code host.testcontainers.internal}), which works on Docker Desktop and Linux alike while the
 * application keeps listening on localhost only.
 */
final class ArcRunContainers implements Startable {

    static final String HOST_ALIAS = "host.testcontainers.internal";
    private static final int PORT = 8085;

    private final String image;
    private final String postgresImage;
    private final String token;
    private final Integer hostPort;
    private Network network;
    private GenericContainer<?> postgres;
    private GenericContainer<?> arcrun;

    /** @param hostPort application port to forward into the network, or {@code null} when ArcRun calls elsewhere */
    ArcRunContainers(String image, String postgresImage, String token, Integer hostPort) {
        this.image = image;
        this.postgresImage = postgresImage;
        this.token = token;
        this.hostPort = hostPort;
    }

    @Override
    @SuppressWarnings("resource")
    public void start() {
        network = Network.newNetwork();
        postgres = new GenericContainer<>(DockerImageName.parse(postgresImage))
                .withNetwork(network)
                .withNetworkAliases("arcrun-db")
                .withEnv("POSTGRES_USER", "arcrun")
                .withEnv("POSTGRES_PASSWORD", "arcrun")
                .withEnv("POSTGRES_DB", "arcrun")
                .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\n", 2));
        postgres.start();

        arcrun = new GenericContainer<>(DockerImageName.parse(image))
                .withNetwork(network)
                .withNetworkAliases("arcrun")
                .withEnv("DATABASE_URL", "postgres://arcrun:arcrun@arcrun-db:5432/arcrun")
                .withEnv("HOST_URL", "http://arcrun:" + PORT)
                .withEnv("PORT", String.valueOf(PORT))
                // The application runs on the host, a private address: let ArcRun call it.
                .withEnv("ALLOWED_HOSTNAMES", HOST_ALIAS)
                .withEnv("SKIP_SSRF_VALIDATION", "1")
                .withEnv("WORKER_LOOP_INTERVAL_MS", "200")
                .withEnv("WEBHOOK_DELIVERY_INTERVAL_MS", "200")
                .withExposedPorts(PORT)
                .waitingFor(Wait.forHttp("/ready").forPort(PORT).forStatusCode(200))
                .withStartupTimeout(Duration.ofMinutes(2));
        if (token != null && !token.isBlank()) {
            arcrun.withEnv("AUTH_TOKEN", token);
        }
        if (hostPort != null) {
            // Must happen before the container starts so it gets the forwarding route.
            Testcontainers.exposeHostPorts(hostPort);
        }
        arcrun.start();
    }

    @Override
    public String getConnectionInfo() {
        return "http://" + arcrun.getHost() + ":" + arcrun.getMappedPort(PORT);
    }

    @Override
    public String getContainerId() {
        return arcrun == null ? null : arcrun.getContainerId();
    }

    @Override
    public void close() {
        if (arcrun != null) {
            arcrun.stop();
        }
        if (postgres != null) {
            postgres.stop();
        }
        if (network != null) {
            network.close();
        }
    }
}
