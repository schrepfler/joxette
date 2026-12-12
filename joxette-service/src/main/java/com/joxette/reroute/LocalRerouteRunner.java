package com.joxette.reroute;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.ThresholdCompactionTrigger;
import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexConfigRepository;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.management.ConfigRepository;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.replay.CassetteLifecycleService;
import com.joxette.replay.MessageRouter;
import com.joxette.reroute.RerouteJob.RerouteError;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;

/**
 * Runs re-route jobs in this process (delta spec 5.1: no claim polling, {@code POST} hands the job over here). Each
 * job runs on a {@link BackgroundTaskRegistry} virtual thread, at most {@code joxette.reroute.max-concurrent} at once;
 * the others wait {@code PENDING}. At startup, jobs a previous process left running are {@code INTERRUPTED} and
 * {@code PENDING} ones are started again.
 */
@Component
public class LocalRerouteRunner implements RerouteRunner {

    private static final Logger log = LoggerFactory.getLogger(LocalRerouteRunner.class);

    private final RerouteServices services;
    private final BackgroundTaskRegistry tasks;
    private final Semaphore slots;
    private volatile Consumer<RerouteJob> afterChunk = j -> {};
    private volatile RerouteTimings timings = RerouteTimings.NONE;

    @Autowired
    public LocalRerouteRunner(RerouteJobRepository jobs, MessageRouter router, ConfigRepository config,
                              IndexConfigRepository index, RulesGate gate, ChunkApply apply, KnownEntityDeltas deltas,
                              CassetteLifecycleService lifecycle, CompactionLockManager locks,
                              DuckLakeWriteChannel channel, ThresholdCompactionTrigger compaction,
                              BackgroundTaskRegistry tasks, RerouteMetrics metrics,
                              @Qualifier("rerouteDuckDbConnection") Connection rerouteConn, JoxetteProperties props) {
        this.services = new RerouteServices(jobs, router, config, index, gate, apply, deltas, lifecycle, locks, channel,
                compaction, metrics, rerouteConn, props.getReroute(),
                ReroutePlanner.defaultTempDirectory(props.getCatalog().getPath()));
        this.tasks = tasks;
        this.slots = new Semaphore(Math.max(1, props.getReroute().getMaxConcurrent()), true);
    }

    /** Test seam: called after each applied chunk with the job as written. */
    void afterChunk(Consumer<RerouteJob> hook) {
        this.afterChunk = hook;
    }

    /** Test seam: where each job's time goes (the benchmark). */
    void timings(RerouteTimings timings) {
        this.timings = timings;
    }

    /**
     * Never throws: when no thread can be started (shutting down), the job is {@code INTERRUPTED} with reason
     * {@code runner-unavailable} instead of being left {@code PENDING}.
     */
    @Override
    public void start(String jobId) {
        try {
            tasks.submit("reroute-" + jobId, () -> run(jobId));
        } catch (RuntimeException e) {
            log.warn("Re-route job {} could not be started: {}", jobId, e.toString());
            try {
                services.jobs().transition(jobId, Set.of(RerouteStatus.PENDING), RerouteStatus.INTERRUPTED, null,
                        new RerouteError("runner-unavailable", "the job could not be started: " + e.getMessage()));
            } catch (SQLException | RuntimeException ex) {
                log.warn("Re-route job {}: could not record that it did not start: {}", jobId, ex.toString());
            }
        }
    }

    private void run(String jobId) {
        try {
            slots.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();   // shutting down before it started: it stays PENDING for the next start
            return;
        }
        try {
            new RerouteJobRun(services, jobId, afterChunk, timings).run();
        } catch (SQLException | RuntimeException e) {
            log.warn("Re-route job {} could not be run: {}", jobId, e.toString());
        } finally {
            slots.release();
        }
    }

    /**
     * Startup, while the bean is created (before the web server takes requests, so no job of this process can be
     * running yet): jobs left running by a previous process are {@code INTERRUPTED}, {@code CANCELLING} ones
     * {@code CANCELLED}.
     */
    @PostConstruct
    public void recoverInterrupted() {
        try {
            int n = services.jobs().markRunningInterrupted();
            if (n > 0) log.warn("Re-route: {} job(s) left running by a previous process marked INTERRUPTED or CANCELLED", n);
        } catch (SQLException | RuntimeException e) {
            log.warn("Re-route: startup recovery of jobs failed: {}", e.toString());
        }
    }

    /** Once the application is ready, {@code PENDING} jobs start (a job already started loses its claim harmlessly). */
    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        try {
            for (String id : services.jobs().pendingIds()) start(id);
        } catch (SQLException | RuntimeException e) {
            log.warn("Re-route: starting pending jobs failed: {}", e.toString());
        }
    }
}
