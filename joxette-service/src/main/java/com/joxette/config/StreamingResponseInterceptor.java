package com.joxette.config;

import com.joxette.replay.StreamCancellation;
import com.joxette.replay.StreamingResponseContext;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.async.AsyncWebRequest;
import org.springframework.web.context.request.async.CallableProcessingInterceptor;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Async handling of {@code Callable}-based requests: every {@code Callable},
 * {@code WebAsyncTask} and {@code StreamingResponseBody} handler. Today only the
 * NDJSON replay streams ({@code StreamingResponseBody}) use them; a future
 * {@code Callable} endpoint would get the same timeout.
 *
 * <p><b>Timeout.</b> Sets the async timeout of {@code Callable}-based async requests — in Joxette, the
 * {@code StreamingResponseBody} (NDJSON) replay streams — to
 * {@code joxette.replay.stream-timeout}, overriding both
 * {@code spring.mvc.async.request-timeout} and the servlet container's default
 * (Tomcat: 30 s), which otherwise cut every long NDJSON replay after 30 s.
 * A zero or negative timeout (the default) means none: the stream runs until it
 * finishes or the client disconnects. SSE streams set their own timeout
 * ({@code new SseEmitter(0L)}) and are not affected.
 *
 * <p>The stream normally stops itself at the deadline ({@link StreamCancellation}).
 * When the container's timeout fires, Spring interrupts the streaming thread and
 * then completes the response; {@link #handleTimeout} marks the stream timed out
 * and holds the completion back (up to {@code frameGrace}) until the streaming
 * thread has returned, so the stream can write its terminal {@code {"_error":…}}
 * line first. Best effort: a stream stuck in one long call past the grace is
 * completed without it. {@link #handleError} (client gone) marks the stream so it
 * stops at its next record.
 *
 * <p><b>Flushing.</b> Binds the request's response to the streaming thread as
 * {@link StreamingResponseContext} so the stream can flush each line to the client
 * (see there for why the stream Spring hands over cannot).
 */
public final class StreamingResponseInterceptor implements CallableProcessingInterceptor {

    private static final Logger log = LoggerFactory.getLogger(StreamingResponseInterceptor.class);
    private static final String DONE_ATTRIBUTE = StreamingResponseInterceptor.class.getName() + ".done";
    private static final String CANCELLATION_ATTRIBUTE =
            StreamingResponseInterceptor.class.getName() + ".cancellation";

    private final long timeoutMillis;
    private final Duration frameGrace;

    public StreamingResponseInterceptor(Duration timeout, Duration frameGrace) {
        this.timeoutMillis = timeout == null || timeout.isNegative() ? 0L : timeout.toMillis();
        this.frameGrace = frameGrace;
    }

    @Override
    public <T> void beforeConcurrentHandling(NativeWebRequest request, Callable<T> task) {
        // Runs before the async request starts, so the timeout can still be changed.
        if (request instanceof AsyncWebRequest asyncRequest) {
            asyncRequest.setTimeout(timeoutMillis);
        }
        request.setAttribute(DONE_ATTRIBUTE, new CountDownLatch(1), RequestAttributes.SCOPE_REQUEST);
        request.setAttribute(CANCELLATION_ATTRIBUTE, StreamCancellation.start(timeoutMillis),
                RequestAttributes.SCOPE_REQUEST);
    }

    @Override
    public <T> void preProcess(NativeWebRequest request, Callable<T> task) {
        // Runs on the streaming thread just before the stream body. The native response
        // is Spring's async lifecycle wrapper, safe to use until the request completes.
        StreamingResponseContext.bind(request.getNativeResponse(HttpServletResponse.class), cancellation(request));
    }

    @Override
    public <T> void postProcess(NativeWebRequest request, Callable<T> task, Object concurrentResult) {
        // Runs on the streaming thread once the stream body has returned, error or not.
        StreamingResponseContext.unbind();
        if (request.getAttribute(DONE_ATTRIBUTE, RequestAttributes.SCOPE_REQUEST) instanceof CountDownLatch done) {
            done.countDown();
        }
    }

    @Override
    public <T> Object handleTimeout(NativeWebRequest request, Callable<T> task) {
        // The streaming thread has just been interrupted (an interrupt it may lose, see
        // StreamCancellation); mark it timed out and give it time to write its terminal
        // error frame before Spring completes the response.
        StreamCancellation cancellation = cancellation(request);
        if (cancellation != null) {
            cancellation.cancel(StreamCancellation.Reason.TIMEOUT);
        }
        if (request.getAttribute(DONE_ATTRIBUTE, RequestAttributes.SCOPE_REQUEST) instanceof CountDownLatch done) {
            try {
                if (!done.await(frameGrace.toMillis(), TimeUnit.MILLISECONDS)) {
                    log.debug("Stream did not finish within {} of its timeout; completing the response", frameGrace);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return RESULT_NONE;
    }

    @Override
    public <T> Object handleError(NativeWebRequest request, Callable<T> task, Throwable t) {
        StreamCancellation cancellation = cancellation(request);
        if (cancellation != null) {
            cancellation.cancel(StreamCancellation.Reason.CONTAINER_ERROR);
        }
        return RESULT_NONE;
    }

    private static StreamCancellation cancellation(NativeWebRequest request) {
        return request.getAttribute(CANCELLATION_ATTRIBUTE, RequestAttributes.SCOPE_REQUEST)
                instanceof StreamCancellation c ? c : null;
    }
}
