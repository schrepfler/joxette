package com.joxette.telemetry.read;

@FunctionalInterface
public interface LiveSubscription extends AutoCloseable {
    @Override
    void close();
}
