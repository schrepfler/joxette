package com.joxette.management;

import com.fasterxml.jackson.annotation.JsonInclude;

/** A matcher as {@code POST}/{@code PATCH …/matchers} answer it: the stored matcher plus its list's new version. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record MatcherResponse(Integer id, Integer ordinal, String messageType, IdSource idSource, String idExpression,
                              String listVersion) {

    public static MatcherResponse of(EntitySourceConfig.MatcherConfig m, String listVersion) {
        return new MatcherResponse(m.id(), m.ordinal(), m.messageType(), m.idSource(), m.idExpression(), listVersion);
    }
}
