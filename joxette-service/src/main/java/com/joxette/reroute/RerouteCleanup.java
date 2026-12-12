package com.joxette.reroute;

import com.joxette.config.ConditionalOnCompactionRole;
import com.joxette.config.JoxetteProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;

/**
 * Daily cleanup of the job history (spec 11.12): terminal jobs finished more than {@code joxette.reroute.history-days}
 * ago are deleted. Runs on compaction-role nodes; {@code INTERRUPTED} jobs are kept (they can still be resumed).
 */
@Component
@ConditionalOnCompactionRole
public class RerouteCleanup {

    private static final Logger log = LoggerFactory.getLogger(RerouteCleanup.class);

    private final RerouteJobRepository jobs;
    private final JoxetteProperties props;

    public RerouteCleanup(RerouteJobRepository jobs, JoxetteProperties props) {
        this.jobs = jobs;
        this.props = props;
    }

    @Scheduled(cron = "${joxette.reroute.cleanup-schedule:0 30 4 * * *}")
    public void cleanup() {
        Instant cutoff = Instant.now().minus(Duration.ofDays(props.getReroute().getHistoryDays()));
        try {
            int n = jobs.deleteTerminalOlderThan(cutoff);
            if (n > 0) log.info("Re-route: deleted {} finished job(s) older than {} days", n, props.getReroute().getHistoryDays());
        } catch (SQLException | RuntimeException e) {
            log.warn("Re-route: job history cleanup failed: {}", e.toString());
        }
    }
}
