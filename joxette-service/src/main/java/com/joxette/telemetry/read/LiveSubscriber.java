package com.joxette.telemetry.read;

import java.io.IOException;

public interface LiveSubscriber {
    /** Throws when the client is gone; the hub then drops this subscriber. */
    void send(LiveEvent event) throws IOException;

    /** Ends the stream (hub shutdown). */
    void close();
}
