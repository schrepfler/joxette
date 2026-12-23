package com.joxette.replay;

import com.joxette.api.error.InvalidCursorException;
import com.joxette.timeline.StreamCursor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@org.junit.jupiter.api.extension.ExtendWith(CursorSigningKeyTestExtension.class)
class PreviewCursorTest {

    private static final Instant FROM = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-02-01T00:00:00Z");
    private static final String FP = PreviewCursor.fingerprint("order", FROM, TO, List.of("a", "b"));

    @ParameterizedTest
    @ValueSource(strings = {"order-1", "a|b|c", "|", "ünï-コード-😀", "dot.in.id", " "})
    void roundTripsTheEntityId(String id) {
        PreviewCursor decoded = PreviewCursor.decode(new PreviewCursor(id, FP).encode(), FP);
        assertThat(decoded.lastEntityId()).isEqualTo(id);
        assertThat(decoded.fingerprint()).isEqualTo(FP);
    }

    static Stream<String> otherFingerprints() {
        return Stream.of(
                PreviewCursor.fingerprint("payment", FROM, TO, List.of("a", "b")),
                PreviewCursor.fingerprint("order", FROM.plusSeconds(1), TO, List.of("a", "b")),
                PreviewCursor.fingerprint("order", FROM, TO.plusSeconds(1), List.of("a", "b")),
                PreviewCursor.fingerprint("order", FROM, TO, List.of("a")),
                PreviewCursor.fingerprint("order", null, TO, List.of("a", "b")),
                PreviewCursor.fingerprint("order", FROM, null, List.of("a", "b")),
                PreviewCursor.fingerprint("order", FROM, TO, List.of("a", "b"), 1));
    }

    @ParameterizedTest
    @MethodSource("otherFingerprints")
    void rejectsACursorFromAnotherQuery(String other) {
        assertThat(other).isNotEqualTo(FP);
        String encoded = new PreviewCursor("x", FP).encode();
        assertThatThrownBy(() -> PreviewCursor.decode(encoded, other)).isInstanceOf(InvalidCursorException.class);
    }

    @Test
    void nullBoundsDifferFromEachOtherAndFromRealInstants() {
        assertThat(PreviewCursor.fingerprint("o", null, TO, List.of()))
                .isNotEqualTo(PreviewCursor.fingerprint("o", Instant.EPOCH, TO, List.of()))
                .isNotEqualTo(PreviewCursor.fingerprint("o", TO, null, List.of()));
    }

    @Test
    void messageTypeOrderDoesNotMatter() {
        assertThat(PreviewCursor.fingerprint("order", FROM, TO, List.of("b", "a")))
                .isEqualTo(PreviewCursor.fingerprint("order", FROM, TO, List.of("a", "b")));
    }

    static Stream<String> badCursors() {
        String good = new PreviewCursor("x", FP).encode();
        return Stream.of(
                "", "garbage", "eyJ0cyI6MX0.bad-signature",
                good.substring(0, good.length() - 1) + (good.endsWith("A") ? "B" : "A"),
                new StreamCursor(1L, "a", 0, 1L).encode(),
                CursorSignature.sign("sp1|!!!|" + FP),
                CursorSignature.sign("sp1|" + FP),
                CursorSignature.sign("garbage"));
    }

    @ParameterizedTest
    @MethodSource("badCursors")
    void rejectsTamperedForeignAndMalformedCursors(String raw) {
        assertThatThrownBy(() -> PreviewCursor.decode(raw, FP)).isInstanceOf(InvalidCursorException.class);
    }

    @Test
    void rejectsNull() {
        assertThatThrownBy(() -> PreviewCursor.decode(null, FP)).isInstanceOf(InvalidCursorException.class);
    }
}
