package com.joxette.bench.query;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

/**
 * Order-independent result fingerprints (spec 4, 6.5): the row count and the sum, modulo 2^64, of a 64-bit hash per row
 * (the first 8 bytes of the SHA-256 of the row's cells, in column order, as text; BLOBs as their bytes; NULL marked).
 *
 * <p>Columns only an index read adds are left out: {@code ix_stamp}, {@code ix_entities} (events attribution with the
 * index read) and {@code mx_<type>} (matcher dimensions). Everything else must equal L0's.
 */
public final class ResultCheck {

    public record Fingerprint(long rows, String hash) {}

    /** A result's rows, read out (the reading is the measured work; {@link #fingerprint} is not). */
    public static final class Rows {
        private final List<byte[]> rows;

        private Rows(List<byte[]> rows) {
            this.rows = rows;
        }

        public int size() {
            return rows.size();
        }

        public Fingerprint fingerprint() {
            MessageDigest sha = sha256();
            long sum = 0;
            for (byte[] row : rows) {
                byte[] d = sha.digest(row);
                long h = 0;
                for (int i = 0; i < 8; i++) h = (h << 8) | (d[i] & 0xFF);
                sum += h;
            }
            return new Fingerprint(rows.size(), HexFormat.of().toHexDigits(sum));
        }
    }

    private ResultCheck() {
    }

    public static Fingerprint of(ResultSet rs) throws SQLException {
        return capture(rs).fingerprint();
    }

    /** Reads every row of {@code rs} into its canonical bytes. */
    public static Rows capture(ResultSet rs) throws SQLException {
        return capture(rs, null);
    }

    /**
     * {@link #capture(ResultSet)}, with {@code hook}'s bytes for each row (an events row's entity attribution,
     * {@link EventAttribution}) appended to the row's bytes when a hook is given.
     */
    public static Rows capture(ResultSet rs, EventAttribution.RowHook hook) throws SQLException {
        ResultSetMetaData md = rs.getMetaData();
        List<Integer> columns = new ArrayList<>();
        for (int i = 1; i <= md.getColumnCount(); i++) {
            String name = md.getColumnLabel(i).toLowerCase(Locale.ROOT);
            if (name.equals("ix_stamp") || name.equals("ix_entities") || name.startsWith("mx_")) continue;
            columns.add(i);
        }
        List<byte[]> rows = new ArrayList<>();
        java.io.ByteArrayOutputStream row = new java.io.ByteArrayOutputStream();
        while (rs.next()) {
            row.reset();
            for (int i : columns) {
                byte[] cell = md.getColumnType(i) == Types.BLOB || md.getColumnType(i) == Types.BINARY
                        || md.getColumnType(i) == Types.VARBINARY ? rs.getBytes(i) : bytes(rs.getString(i));
                if (cell == null) {
                    row.write(0);
                } else {
                    row.write(1);
                    writeInt(row, cell.length);
                    row.writeBytes(cell);
                }
            }
            if (hook != null) row.writeBytes(hook.row(rs));
            rows.add(row.toByteArray());
        }
        return new Rows(rows);
    }

    private static byte[] bytes(String s) {
        return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
    }

    private static void writeInt(java.io.ByteArrayOutputStream out, int v) {
        out.write(v >>> 24);
        out.write(v >>> 16);
        out.write(v >>> 8);
        out.write(v);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
