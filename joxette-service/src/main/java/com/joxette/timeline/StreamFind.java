package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

/** {@code find=key:<v> | entity:<id> | text:<v> | json:<path>:<v>}. */
public record StreamFind(Kind kind, String path, String value) {

    public enum Kind { KEY, ENTITY, TEXT, JSON }

    public static StreamFind parse(String raw) {
        if (raw == null || raw.isBlank()) return null;
        int colon = raw.indexOf(':');
        if (colon < 0) throw ValidationException.field("find", "must be key:, entity:, text: or json:<path>: (got '" + raw + "')");
        String kind = raw.substring(0, colon);
        String rest = raw.substring(colon + 1);
        StreamFind find = switch (kind) {
            case "key" -> new StreamFind(Kind.KEY, null, rest);
            case "entity" -> new StreamFind(Kind.ENTITY, null, rest);
            case "text" -> new StreamFind(Kind.TEXT, null, rest);
            case "json" -> {
                int end = rest.indexOf(':');
                if (end < 0) throw ValidationException.field("find", "must be json:<path>:<value>");
                String path = rest.substring(0, end);
                if (!StreamLimits.JSON_PATH.matcher(path).matches()) {
                    throw ValidationException.field("find", "JSON path must look like $.a.b[0] (got '" + path + "')");
                }
                yield new StreamFind(Kind.JSON, path, rest.substring(end + 1));
            }
            default -> throw ValidationException.field("find", "kind must be key, entity, text or json (got '" + kind + "')");
        };
        if (find.value().isEmpty()) throw ValidationException.field("find", "value is empty");
        if (find.value().length() > StreamLimits.MAX_VALUE_CHARS) {
            throw ValidationException.field("find", "value longer than " + StreamLimits.MAX_VALUE_CHARS + " characters");
        }
        return find;
    }
}
