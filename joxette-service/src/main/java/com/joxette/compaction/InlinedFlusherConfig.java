package com.joxette.compaction;

import com.joxette.config.JoxetteProperties;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.DuckLakeWriteChannel;
import io.micrometer.core.instrument.Timer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

/**
 * The process's one {@link InlinedFlusher}, shared by compaction, topic compact and the {@code known_entities} rebuilds
 * so they share which tables flush paused straight away. With {@code joxette.compaction.paused-flush-enabled} it falls
 * back to a write-channel flush, timed by {@code joxette.compaction.flush.pause}.
 */
@Configuration
public class InlinedFlusherConfig {

    @Bean
    public InlinedFlusher inlinedFlusher(CompactionLockManager locks, DuckLakeWriteChannel writeChannel,
                                         JoxetteMetrics metrics, JoxetteProperties props) {
        InlinedFlusher flusher = new InlinedFlusher(locks);
        if (props.getCompaction().isPausedFlushEnabled()) {
            InlinedFlusher.PausedFlush onChannel = InlinedFlusher.viaWriteChannel(writeChannel);
            Timer pause = metrics.compactionFlushPause();
            flusher.setPausedFlush(table -> {
                long t0 = System.nanoTime();
                try {
                    return onChannel.flush(table);
                } finally {
                    pause.record(System.nanoTime() - t0, TimeUnit.NANOSECONDS);
                }
            });
        }
        return flusher;
    }
}
