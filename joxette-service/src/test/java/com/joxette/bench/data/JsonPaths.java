package com.joxette.bench.data;

import tools.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;

/** The simple JSONPaths the bench uses ({@code $.a.b[0].c}): field names and array indexes only. */
final class JsonPaths {

    private JsonPaths() {}

    /** Segments: a String is a field name, an Integer an array index. */
    static List<Object> parse(String path) {
        if (!path.startsWith("$")) throw new IllegalArgumentException("not a $ path: " + path);
        List<Object> segments = new ArrayList<>();
        int i = 1;
        while (i < path.length()) {
            char c = path.charAt(i);
            if (c == '.') {
                int j = i + 1;
                while (j < path.length() && path.charAt(j) != '.' && path.charAt(j) != '[') j++;
                segments.add(path.substring(i + 1, j));
                i = j;
            } else if (c == '[') {
                int j = path.indexOf(']', i);
                segments.add(Integer.parseInt(path.substring(i + 1, j)));
                i = j + 1;
            } else {
                throw new IllegalArgumentException("unsupported path: " + path);
            }
        }
        return segments;
    }

    /** The node at the path, or null when absent or JSON null. */
    static JsonNode at(JsonNode root, List<Object> segments) {
        JsonNode n = root;
        for (Object s : segments) {
            if (n == null) return null;
            n = s instanceof Integer idx ? (n.isArray() ? n.get(idx) : null) : (n.isObject() ? n.get((String) s) : null);
        }
        return n == null || n.isNull() || n.isMissingNode() ? null : n;
    }

    static int depth(String path) {
        return parse(path).size();
    }
}
