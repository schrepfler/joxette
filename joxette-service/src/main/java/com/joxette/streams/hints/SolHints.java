package com.joxette.streams.hints;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.List;

/**
 * What the newest messages of an entity type look like, per SOL event: completions for the editor, never a rule (a
 * sample can't show that a field doesn't exist).
 *
 * @param sampledPerEvent most messages read per event
 * @param events          the events with the newest messages first
 * @param eventsCut       there are more events than returned
 * @param recordedFrom    only messages recorded at or after this were looked at, as the lake has more files than one request
 *                        reads; null when all of the window's were
 */
@Schema(description = "Fields seen in the newest messages of each event of an entity type")
public record SolHints(
        @Schema(description = "Most messages read per event") int sampledPerEvent,
        @Schema(description = "At most 50 events, the ones with the newest messages first") List<EventHints> events,
        @Schema(description = "There are more events than returned") boolean eventsCut,
        @JsonInclude(JsonInclude.Include.NON_NULL)
        @Schema(description = "Only messages recorded at or after this were looked at, because the lake has more files "
                + "than one request reads; absent when all of the window's messages were", nullable = true) Instant recordedFrom) {

    public SolHints {
        events = List.copyOf(events);
    }

    /** Hints from every message of the window. */
    public SolHints(int sampledPerEvent, List<EventHints> events, boolean eventsCut) {
        this(sampledPerEvent, events, eventsCut, null);
    }

    /** @param name the event's name in SOL: the message type, else the topic */
    @Schema(description = "One event's fields")
    public record EventHints(
            @Schema(description = "The event's name in SOL: the message type, else the topic") String name,
            @Schema(description = "Messages read; messages over 256 KiB are skipped and not counted") int sampled,
            @Schema(description = "At most 100 fields, most present first") List<FieldHint> fields) {

        public EventHints {
            fields = List.copyOf(fields);
        }
    }

    /**
     * One field. {@code present} and {@code distinct} are 0 for an index field that doesn't read the message value.
     * {@code min} and {@code max} are numbers for a {@code number}, texts for a {@code date}; integers beyond
     * 2^53 - 1 are texts.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Schema(description = "One field of an event")
    public record FieldHint(
            @Schema(description = "What follows `A[0].` in SOL", example = "address.city") String name,
            @Schema(description = "text | number | boolean | date | list | mixed", example = "text") String kind,
            @Schema(description = "A metadata-index field (`ix_<name>`)") boolean indexed,
            @Schema(description = "Share of the sampled messages that have the field, 0 to 1 (a null counts); 0 for an "
                    + "index field read from a header or the key, which is not sampled") double present,
            @Schema(description = "Distinct non-null values in the sample; 0 for a list") int distinct,
            @Schema(description = "The 10 most common values, when at most 50 are distinct") List<ValueCount> values,
            @Schema(description = "A recent value as text, when there are too many for `values`") String example,
            @Schema(description = "Smallest value of a number or date") Object min,
            @Schema(description = "Largest value of a number or date") Object max) {

        public FieldHint {
            values = List.copyOf(values);
        }
    }

    /** Its schema name differs because the timeline's {@code ValueCount} has that one. */
    @Schema(name = "FieldValueCount", description = "A value and how many sampled messages have it")
    public record ValueCount(
            @Schema(description = "Text, number or boolean; an integer beyond 2^53 - 1 is a text") Object value,
            int count) {}
}
