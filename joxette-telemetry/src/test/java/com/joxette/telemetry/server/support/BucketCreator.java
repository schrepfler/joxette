package com.joxette.telemetry.server.support;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

public final class BucketCreator {
    private BucketCreator() {}

    /** Creates {@code bucket} on the S3 endpoint at {@code hostS3Url} (as seen from the test JVM). */
    public static void create(String hostS3Url, String accessKey, String secretKey, String bucket) {
        String endpoint = hostS3Url.replace("localhost", "host.testcontainers.internal");
        int port = Integer.parseInt(hostS3Url.substring(hostS3Url.lastIndexOf(':') + 1));
        org.testcontainers.Testcontainers.exposeHostPorts(port);
        try (GenericContainer<?> aws = new GenericContainer<>(DockerImageName.parse("amazon/aws-cli:2.27.0"))
                .withEnv("AWS_ACCESS_KEY_ID", accessKey)
                .withEnv("AWS_SECRET_ACCESS_KEY", secretKey)
                .withEnv("AWS_DEFAULT_REGION", "us-east-1")
                .withCommand("--endpoint-url", endpoint, "s3", "mb", "s3://" + bucket)
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofSeconds(60)))) {
            aws.start();
        }
    }
}
