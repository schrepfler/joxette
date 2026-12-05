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
        AdminHttpServer admin = null;
        ScheduledExecutorService scheduler = null;
        try {
            TelemetryMetrics metrics = new TelemetryMetrics(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT));
            admin = AdminHttpServer.start(settings.adminPort(), server::isRunning, metrics::scrape);
            Housekeeping housekeeping = new Housekeeping(server, settings);
            scheduler = Executors.newSingleThreadScheduledExecutor(
                    Thread.ofVirtual().name("telemetry-housekeeping").factory());
            long periodMinutes = settings.housekeepingInterval().toMinutes();
            scheduler.scheduleWithFixedDelay(() -> {
                try {
                    metrics.record(housekeeping.run(Instant.now()));
                } catch (RuntimeException e) {
                    log.warn("Telemetry housekeeping run failed", e);
                }
            }, 0, periodMinutes, TimeUnit.MINUTES);
            return new Running(server, admin, scheduler, housekeeping);
        } catch (Exception | Error e) {
            if (scheduler != null) scheduler.shutdownNow();
            if (admin != null) admin.close();
            server.close();
            throw e;
        }
    }

    public static final class Running implements AutoCloseable {
        private final TelemetryServer server;
        private final AdminHttpServer admin;
        private final ScheduledExecutorService scheduler;
        private final Housekeeping housekeeping;

        Running(TelemetryServer server, AdminHttpServer admin, ScheduledExecutorService scheduler,
                Housekeeping housekeeping) {
            this.housekeeping = housekeeping;
            this.server = server;
            this.admin = admin;
            this.scheduler = scheduler;
        }

        public int adminPort() {
            return admin.port();
        }

        @Override
        public void close() {
            // Commit buffered ingest first: otlp_stop() must not wait behind a housekeeping run
            // (which has its own connection), or a SIGKILL after the grace period loses data.
            server.stopIngest();
            housekeeping.stop();
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) scheduler.shutdownNow();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            admin.close();
            server.close();
        }
    }
}
