package com.joxette.streams.replay;

import com.joxette.replay.EntityReplayService.SessionStart;
import java.time.Duration;
import java.util.List;

/** Supplies entity sessions in {@code (firstTs, entityId)} order, and each session's schedule on demand. */
public interface SessionSource {

    /** Next page of session starts; the source keeps its own paging state. Empty means exhausted. */
    List<SessionStart> next(int limit);

    /** The session's messages with absolute offsets ({@code startOffset} + schedule offset). */
    List<ScheduledMessage> schedule(SessionStart s, Duration startOffset);
}
