package com.joxette.telemetry.server;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class TelemetryMain {

    private static final Logger log = LoggerFactory.getLogger(TelemetryMain.class);

    private TelemetryMain() {}

    public static void main(String[] args) throws Exception {
        Running running = start(System.getenv());
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down telemetry server");
            running.close();
            stopped.countDown();
        }, "telemetry-shutdown"));
        stopped.await();
    }

    static Running start(Map<String, String> env) throws Exception {
        TelemetrySettings settings = TelemetrySettings.fromEnv(env);
        TelemetryServer server = TelemetryServer.start(settings);
        TelemetryMetrics metrics = new TelemetryMetrics(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT));
        AdminHttpServer admin;
        try {
            admin = AdminHttpServer.start(settings.adminPort(), server::isRunning, metrics::scrape);
        } catch (Exception e) {
            server.close();
            throw e;
        }
        Housekeeping housekeeping = new Housekeeping(server, settings);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("telemetry-housekeeping").factory());
        long periodMinutes = settings.housekeepingInterval().toMinutes();
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                metrics.record(housekeeping.run(Instant.now()));
            } catch (RuntimeException e) {
                log.warn("Telemetry housekeeping run failed", e);
            }
        }, 0, periodMinutes, TimeUnit.MINUTES);
        return new Running(server, admin, scheduler);
    }

    public static final class Running implements AutoCloseable {
        private final TelemetryServer server;
        private final AdminHttpServer admin;
        private final ScheduledExecutorService scheduler;

        Running(TelemetryServer server, AdminHttpServer admin, ScheduledExecutorService scheduler) {
            this.server = server;
            this.admin = admin;
            this.scheduler = scheduler;
        }

        public int adminPort() {
            return admin.port();
        }

        @Override
        public void close() {
            scheduler.shutdownNow();
            try {
                scheduler.awaitTermination(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            admin.close();
            server.close();
        }
    }
}
