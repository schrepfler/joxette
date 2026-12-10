package com.joxette.timeline;

/** A stream query stopped by its {@link CancelToken}; callers translate it (the preview answers 409 superseded). */
public final class QueryCancelledException extends RuntimeException {

    public QueryCancelledException() {
        super("stream query cancelled");
    }
}
