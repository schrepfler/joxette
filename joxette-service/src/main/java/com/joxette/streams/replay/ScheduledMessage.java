package com.joxette.streams.replay;

import com.joxette.replay.EntityRecord;
import java.time.Duration;

/** One message of a merged replay; {@code offset} is measured from the replay start. */
public record ScheduledMessage(EntityRecord record, Duration offset) {}
