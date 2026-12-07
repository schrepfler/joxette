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
    void rejectsAValidlySignedButMalformedOrUnprefixedPayload() {
        String unprefixed = com.joxette.replay.CursorSignature.sign(
                java.util.Base64.getUrlEncoder().withoutPadding().encodeToString("1|0|1|a".getBytes()));
        for (String signed : new String[]{com.joxette.replay.CursorSignature.sign("garbage"),
                com.joxette.replay.CursorSignature.sign("s1|garbage"), unprefixed}) {
            assertThatThrownBy(() -> StreamCursor.decode(signed)).isInstanceOf(InvalidCursorException.class);
        }
    }

    @Test
    void rejectsATamperedSignature() {
        String encoded = new StreamCursor(1L, "a", 0, 1L).encode();
        String tampered = encoded.substring(0, encoded.length() - 1) + (encoded.endsWith("A") ? "B" : "A");
        assertThatThrownBy(() -> StreamCursor.decode(tampered)).isInstanceOf(InvalidCursorException.class);
    }

    @Test
    void rejectsACursorWhosePayloadWasEdited() {
        String encoded = new StreamCursor(1L, "a", 0, 1L).encode();
        String tampered = "X" + encoded.substring(1);
        assertThatThrownBy(() -> StreamCursor.decode(tampered)).isInstanceOf(InvalidCursorException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"o-1", "with|pipes|and spaces", "ünï"})
    void roundTripsAnEntityId(String entityId) {
        StreamCursor c = new StreamCursor(1_796_515_200_123_456L, "orders.events", 2, 99_000L, entityId);
        assertThat(StreamCursor.decode(c.encode())).isEqualTo(c);
    }

    @Test
    void aCursorWithoutAnEntityIdKeepsTheOriginalEncoding() {
        String v1 = com.joxette.replay.CursorSignature.sign("s1|" + java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString("1|0|1|a".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        assertThat(StreamCursor.decode(v1)).isEqualTo(new StreamCursor(1L, "a", 0, 1L));
        assertThat(StreamCursor.decode(v1).entityId()).isNull();
        assertThat(new StreamCursor(1L, "a", 0, 1L).encode()).isEqualTo(v1);
    }
}
