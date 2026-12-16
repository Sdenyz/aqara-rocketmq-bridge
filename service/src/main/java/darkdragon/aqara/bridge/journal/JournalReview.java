package darkdragon.aqara.bridge.journal;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.UUID;

/** Stream the retained range before any expiration. Only the known blank defect is separable. */
record JournalReview(long floor, long valid, long blanks, long excluded, String receipt) {
    static final class InvalidHistory extends SQLException {
        InvalidHistory() {
            super("Invalid retained journal data");
        }
    }

    static Report decode(String json) throws InvalidHistory {
        try {
            return Report.decode(json);
        } catch (IOException | IllegalArgumentException malformed) {
            throw new InvalidHistory();
        }
    }

    private static long number(ResultSet row, String column) throws SQLException {
        Object field = row.getObject(column);
        if (!(field instanceof Long || field instanceof Integer) || row.getLong(column) < 0) {
            throw new InvalidHistory();
        }
        return row.getLong(column);
    }

    private static String uuid(String text) throws InvalidHistory {
        if (text == null || text.length() != 36 || !UUID.fromString(text).toString().equals(text)) {
            throw new InvalidHistory();
        }
        return text;
    }

    // Only rebuilt databases have this optional v2 table. This count outlives
    // cursor eviction and restarts. It never authorizes a client to skip a row.
    private static long excluded(Connection db) throws SQLException {
        try (var statement = db.createStatement();
             var result = statement.executeQuery("SELECT 1 FROM sqlite_master WHERE type='table' AND name='recovery'")) {
            if (!result.next()) {
                return 0;
            }
        }
        try (var statement = db.createStatement();
             var result = statement.executeQuery("SELECT excluded FROM recovery")) {
            if (!result.next()) {
                throw new InvalidHistory();
            }
            long count = number(result, "excluded");
            if (count == 0 || result.next()) {
                throw new InvalidHistory();
            }
            return count;
        }
    }

    /** When provided, the insert belongs to a fresh, separate journal inside one transaction. */
    static JournalReview scan(Connection db, PreparedStatement insert) throws SQLException {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            var digest = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), sha));
            long latest;
            long floor;
            int version;
            try (var statement = db.createStatement();
                 var schema = statement.executeQuery("PRAGMA user_version")) {
                version = schema.getInt(1);
                if (version != 1 && version != JournalStore.VERSION) {
                    throw new InvalidHistory();
                }
                digest.writeInt(version);
            }
            try (var statement = db.createStatement();
                 var meta = statement.executeQuery("SELECT id, owner, stream, latest, floor, floor_token FROM meta")) {
                if (!meta.next() || number(meta, "id") != 1 || !(meta.getObject("owner") instanceof String owner)
                        || !owner.matches("[0-9a-f]{64}")) {
                    throw new InvalidHistory();
                }
                latest = number(meta, "latest");
                floor = number(meta, "floor");
                digest.writeUTF(owner);
                digest.writeUTF(uuid(meta.getString("stream")));
                digest.writeLong(latest);
                digest.writeLong(floor);
                digest.writeUTF(uuid(meta.getString("floor_token")));
                if (meta.next() || latest < floor || latest - floor > 50_000) {
                    throw new InvalidHistory();
                }
            }
            long excluded = excluded(db);
            digest.writeLong(excluded);
            long cursor = floor;
            long blanks = 0;
            long valid = 0;
            long importedAt = System.currentTimeMillis();
            String retries = version == 1 ? "0 AS retries" : "retries";
            try (var statement = db.createStatement();
                 var row = statement.executeQuery("SELECT cursor,token,message,item,received,stored,report,"
                         + retries + " FROM events ORDER BY cursor")) {
                while (row.next()) {
                    if (number(row, "cursor") != ++cursor || cursor > latest
                            || number(row, "item") > 255 || number(row, "retries") > Integer.MAX_VALUE
                            || !(row.getObject("message") instanceof byte[] message) || message.length == 0
                            || !(row.getObject("report") instanceof String report)) {
                        throw new InvalidHistory();
                    }
                    digest.writeLong(cursor);
                    digest.writeUTF(uuid(row.getString("token")));
                    digest.writeInt(message.length);
                    digest.write(message);
                    digest.writeInt(row.getInt("item"));
                    digest.writeLong(number(row, "received"));
                    digest.writeLong(number(row, "stored"));
                    digest.writeInt(row.getInt("retries"));
                    digest.writeUTF(report);
                    try {
                        Report.decode(report);
                    } catch (Report.BlankResource defect) {
                        blanks++;
                        continue;
                    }
                    valid++;
                    if (insert != null) {
                        insert.setLong(1, valid);
                        insert.setString(2, UUID.randomUUID().toString());
                        insert.setBytes(3, message);
                        insert.setInt(4, row.getInt("item"));
                        insert.setLong(5, row.getLong("received"));
                        insert.setLong(6, importedAt);
                        insert.setString(7, report);
                        insert.setInt(8, row.getInt("retries"));
                        if (insert.executeUpdate() != 1) {
                            throw new SQLException("Incomplete journal copy");
                        }
                    }
                }
            }
            if (cursor != latest) {
                throw new InvalidHistory();
            }
            return new JournalReview(floor, valid, blanks, excluded, HexFormat.of().formatHex(sha.digest()));
        } catch (IOException | IllegalArgumentException malformed) {
            throw new InvalidHistory();
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
