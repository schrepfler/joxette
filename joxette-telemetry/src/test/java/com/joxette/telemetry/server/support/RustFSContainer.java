package com.joxette.telemetry.server.support;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * Testcontainers wrapper for <a href="https://rustfs.com">RustFS</a>, the S3-compatible
 * object store used by {@code docker-compose.yml}.
 *
 * <p>Replaces {@code MinIOContainer}: MinIO stopped publishing images and the
 * {@code minio/minio} repository is gone from Docker Hub. The accessors mirror
 * {@code MinIOContainer} ({@link #getS3URL()}, {@link #getUserName()},
 * {@link #getPassword()}) so integration tests swap over with no other changes.
 *
 * <p>Copy of joxette-service's test helper; keep the two in sync.
 *
 * <p>The image is pinned so a RustFS release cannot change test behaviour silently;
 * bump {@link #DEFAULT_IMAGE} deliberately.
 */
public class RustFSContainer extends GenericContainer<RustFSContainer> {

    public static final DockerImageName DEFAULT_IMAGE = DockerImageName.parse("rustfs/rustfs:1.0.7");

    private static final int S3_PORT = 9000;
    private static final String DEFAULT_USER = "rustfsadmin";
    private static final String DEFAULT_PASSWORD = "rustfsadmin";

    private final String userName;
    private final String password;

    public RustFSContainer() {
        this(DEFAULT_IMAGE, DEFAULT_USER, DEFAULT_PASSWORD);
    }

    public RustFSContainer(DockerImageName image, String userName, String password) {
        super(image);
        this.userName = userName;
        this.password = password;
        withExposedPorts(S3_PORT);
        withEnv("RUSTFS_ACCESS_KEY", userName);
        withEnv("RUSTFS_SECRET_KEY", password);
        withEnv("RUSTFS_REGION", "us-east-1");
        withEnv("RUSTFS_CONSOLE_ENABLE", "false");
        // /health answers 200 as soon as the HTTP listener is up, before IAM and storage
        // are connected, and S3 calls in that window get a 503. /health/ready only
        // returns 200 once RustFS can actually serve requests.
        waitingFor(Wait.forHttp("/health/ready").forPort(S3_PORT).forStatusCode(200)
                .withStartupTimeout(Duration.ofSeconds(60)));
    }

    /** S3 endpoint URL reachable from the test JVM, e.g. {@code http://localhost:32768}. */
    public String getS3URL() {
        return "http://" + getHost() + ":" + getMappedPort(S3_PORT);
    }

    public String getUserName() {
        return userName;
    }

    public String getPassword() {
        return password;
    }
}
