package com.joxette.replay;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.PreconditionFailedException;
import com.joxette.api.error.ValidationException;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SseReplayHandlerProblemPayloadTest {

    @Test
    void reasonIsCarriedIntoStreamingFrames() {
        Map<String, Object> p = SseReplayHandler.problemPayload(new ConflictException("x").withReason("superseded"));
        assertThat(p).containsEntry("errorCode", "ERR_CONFLICT").containsEntry("reason", "superseded")
                .doesNotContainKeys("currentVersion", "errors");
    }

    @Test
    void currentVersionIsCarried() {
        Map<String, Object> p = SseReplayHandler.problemPayload(PreconditionFailedException.listChanged("list", "a", "b"));
        assertThat(p).containsEntry("status", 412).containsEntry("currentVersion", "b").doesNotContainKey("reason");
    }

    @Test
    void concurrentWriteHasReasonButNoCurrentVersion() {
        Map<String, Object> p = SseReplayHandler.problemPayload(PreconditionFailedException.concurrentWrite("list"));
        assertThat(p).containsEntry("reason", "concurrent-write").doesNotContainKey("currentVersion");
    }

    @Test
    void validationErrorsAreCarried() {
        Map<String, Object> p = SseReplayHandler.problemPayload(ValidationException.field("f", "bad"));
        assertThat(p.get("errors")).isEqualTo(List.of(Map.of("field", "f", "message", "bad")));
    }

    @Test
    void plainThrowablesStayGeneric() {
        assertThat(SseReplayHandler.problemPayload(new RuntimeException("secret")))
                .containsEntry("status", 500).doesNotContainKeys("reason", "errors");
    }
}
