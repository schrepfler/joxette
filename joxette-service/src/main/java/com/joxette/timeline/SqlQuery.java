package com.joxette.timeline;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** A statement and its positional parameters. User input only ever travels in {@code params}. */
public record SqlQuery(String sql, List<Object> params) {

    public SqlQuery {
        params = Collections.unmodifiableList(new ArrayList<>(params));
    }

    public void bind(PreparedStatement ps) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            ps.setObject(i + 1, params.get(i));
        }
    }
}
