package com.joxette.timeline;

import com.joxette.api.error.InvalidCursorException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// CursorSignature throws until a key is installed; in production CursorSigningKey does that.
@org.junit.jupiter.api.extension.ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class StreamCursorTest {

    @Test
    void roundTrips() {
        StreamCursor c = new StreamCursor(1_796_515_200_123_456L, "feed.betgenius.fixture.v1", 2, 99_000L);
        assertThat(StreamCursor.decode(c.encode())).isEqualTo(c);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "garbage", "eyJ0cyI6MX0.bad-signature"})
    void rejectsTamperedOrMalformedCursors(String raw) {
        assertThatThrownBy(() -> StreamCursor.decode(raw)).isInstanceOf(InvalidCursorException.class);
    }

    @Test
    void rejectsACursorWhosePayloadWasEdited() {
        String encoded = new StreamCursor(1L, "a", 0, 1L).encode();
        String tampered = "X" + encoded.substring(1);
        assertThatThrownBy(() -> StreamCursor.decode(tampered)).isInstanceOf(InvalidCursorException.class);
    }
}
