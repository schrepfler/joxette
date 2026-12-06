package com.joxette.telemetry.read;

import java.io.IOException;

public interface LiveSubscriber {
    /**
     * Must not block: the hub calls it from the poller thread, so a slow client would delay the
     * other subscribers of the same key. Implementations queue and drain on their own thread.
     * Throws when the client is gone; the hub then drops this subscriber.
     */
    void send(LiveEvent event) throws IOException;

    /** Ends the stream (hub shutdown). */
    void close();
}
