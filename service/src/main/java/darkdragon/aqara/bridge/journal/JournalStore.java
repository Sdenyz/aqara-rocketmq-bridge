package darkdragon.aqara.bridge.journal;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Single connection. EventJournal serializes calls and never lends a ResultSet to a reader. */
final class JournalStore implements AutoCloseable {
    static final int VERSION = 2;
    static final int MAX_PAGES = 16_384;
    private final Path file;
    private final Path wal;
    private final FileChannel lock;
    private final Object fileKey;
    private boolean uncertain;
    private long excluded;
    private Connection db;

    record Bounds(String stream, long latest, long floor, String floorToken) {}
    record Row(long cursor, String token, int item, long received, String json, int retries) {}
    record Item(int index, String json) {}

    JournalStore(Path directory, String owner) throws IOException, SQLException {
        checkDirectory(directory, true);
        file = directory.resolve("events.db");
        wal = directory.resolve("events.db-wal");
        Path marker = directory.resolve("journal.lock");
        boolean fresh = !Files.exists(marker) && !Files.exists(file) && !Files.exists(wal)
                && !Files.exists(directory.resolve("events.db-shm"));
        lock = FileChannel.open(marker, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            if (lock.tryLock() == null || (!fresh && (!Files.isRegularFile(file) || Files.size(file) == 0))) {
                throw new IOException("Missing or in-use journal");
            }
            db = DriverManager.getConnection("jdbc:sqlite:" + file.toAbsolutePath());
            fileKey = Files.readAttributes(file, BasicFileAttributes.class).fileKey();
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
            configure();
            migrate(fresh, owner);
        } catch (IOException | SQLException | RuntimeException failure) {
            close();
            throw failure;
        }
    }

    static void checkDirectory(Path directory, boolean allowCreate) throws IOException {
        if (directory.toAbsolutePath().normalize().getParent() == null || directory.toString().contains("?")) {
            throw new IOException("Invalid journal directory");
        }
        var privateMode = PosixFilePermissions.fromString("rwx------");
        if (allowCreate) {
            Files.createDirectories(directory, PosixFilePermissions.asFileAttribute(privateMode));
        }
        // Do not chmod an existing shared directory supplied by mistake.
        if (Files.isSymbolicLink(directory) || !Files.getPosixFilePermissions(directory).equals(privateMode)) {
            throw new IOException("Journal requires a private directory");
        }
        Path file = directory.resolve("events.db");
        Path wal = directory.resolve("events.db-wal");
        Path marker = directory.resolve("journal.lock");
        for (Path path : List.of(file, wal, marker, directory.resolve("events.db-shm"),
                directory.resolve("events.db-journal"))) {
            if (Files.isSymbolicLink(path)) {
                throw new IOException("Unsafe journal file");
            }
        }
    }

    void checkFile() throws SQLException {
        try {
            if (uncertain || fileKey == null || !fileKey.equals(Files.readAttributes(file, BasicFileAttributes.class,
                    java.nio.file.LinkOption.NOFOLLOW_LINKS).fileKey())) {
                throw new SQLException("Journal replaced or transaction outcome uncertain");
            }
        } catch (IOException error) {
            throw new SQLException("Cannot verify journal identity", error);
        }
    }

    private void configure() throws SQLException {
        execute("PRAGMA busy_timeout=2000");
        if (!"ok".equals(scalar("PRAGMA quick_check")) || number("PRAGMA page_size") != 4096
                || number("PRAGMA max_page_count=" + MAX_PAGES) != MAX_PAGES
                || !"wal".equalsIgnoreCase(scalar("PRAGMA journal_mode=WAL"))) {
            throw new SQLException("Invalid SQLite journal");
        }
        execute("PRAGMA synchronous=FULL");
        execute("PRAGMA trusted_schema=OFF");
        execute("PRAGMA cache_spill=OFF");
        execute("PRAGMA wal_autocheckpoint=256");
        execute("PRAGMA journal_size_limit=1048576");
        if (number("PRAGMA synchronous") != 2) {
            throw new SQLException("Durability unavailable");
        }
    }

    private void migrate(boolean fresh, String owner) throws SQLException {
        transaction(() -> {
            long version = number("PRAGMA user_version");
            if (fresh && version == 0 && number("SELECT count(*) FROM sqlite_master") == 0) {
                execute("""
                        CREATE TABLE meta(
                            id INTEGER PRIMARY KEY CHECK(id=1), owner TEXT NOT NULL, stream TEXT NOT NULL,
                            latest INTEGER NOT NULL, floor INTEGER NOT NULL, floor_token TEXT NOT NULL,
                            CHECK(latest >= floor AND floor >= 0))
                        """);
                update("INSERT INTO meta VALUES(1,?,?,0,0,?)", owner, uuid(), uuid());
                execute("""
                        CREATE TABLE events(
                            cursor INTEGER PRIMARY KEY, token TEXT NOT NULL, message BLOB NOT NULL,
                            item INTEGER NOT NULL, received INTEGER NOT NULL, stored INTEGER NOT NULL,
                            report TEXT NOT NULL, UNIQUE(message,item))
                        """);
                execute("PRAGMA user_version=1");
                version = 1;
            }
            if (version < 1 || version > VERSION || !owner.equals(scalar("SELECT owner FROM meta WHERE id=1"))) {
                throw new SQLException("Unknown schema or account mismatch");
            }
            if (version == 1) {
                execute("ALTER TABLE events ADD COLUMN retries INTEGER NOT NULL DEFAULT 0");
                execute("CREATE INDEX expiry ON events(stored)");
                execute("PRAGMA user_version=2");
            }
            // Inspect every row, including expired ones, before opening the consumer.
            var review = JournalReview.scan(db, null);
            excluded = review.excluded();
            if (review.blanks() != 0) {
                throw new JournalReview.InvalidHistory();
            }
            return true;
        });
    }

    long excluded() {
        return excluded;
    }

    void importReviewed(Connection source, JournalReview approved) throws SQLException {
        long totalExcluded = Math.addExact(approved.excluded(), approved.blanks());
        transaction(() -> {
            if (bounds().latest() != 0 || approved.blanks() == 0) {
                throw new SQLException("Recovery requires a fresh destination and confirmed defect");
            }
            try (var insert = db.prepareStatement("""
                    INSERT INTO events(cursor,token,message,item,received,stored,report,retries)
                    VALUES(?,?,?,?,?,?,?,?)
                    """)) {
                if (!approved.equals(JournalReview.scan(source, insert))) {
                    throw new SQLException("Review changed");
                }
            }
            execute("CREATE TABLE recovery(id INTEGER PRIMARY KEY CHECK(id=1), excluded INTEGER NOT NULL CHECK(excluded>0))");
            update("INSERT INTO recovery VALUES(1,?)", totalExcluded);
            update("UPDATE meta SET latest=?", approved.valid());
            JournalReview copied = JournalReview.scan(db, null);
            if (copied.blanks() != 0 || copied.valid() != approved.valid() || copied.excluded() != totalExcluded) {
                throw new SQLException("Failed copy verification");
            }
            return true;
        });
        excluded = totalExcluded;
    }

    Bounds bounds() throws SQLException {
        try (var statement = db.createStatement();
             var row = statement.executeQuery("SELECT stream,latest,floor,floor_token FROM meta WHERE id=1")) {
            if (!row.next()) {
                throw new SQLException("Missing journal metadata");
            }
            return new Bounds(row.getString(1), row.getLong(2), row.getLong(3), row.getString(4));
        }
    }

    boolean append(byte[] key, List<Item> items, long received, int retries, long now, long age, int limit)
            throws SQLException {
        return transaction(() -> {
            if (scalar("SELECT 1 FROM events WHERE message=? LIMIT 1", key) != null) {
                return false;
            }
            long cursor = number("SELECT latest FROM meta");
            long stored = Math.max(now, number("SELECT coalesce(max(stored),0) FROM events"));
            try (var insert = db.prepareStatement("""
                    INSERT INTO events(cursor,token,message,item,received,stored,report,retries)
                    VALUES(?,?,?,?,?,?,?,?)
                    """)) {
                for (Item item : items) {
                    cursor = Math.incrementExact(cursor);
                    bind(insert, cursor, uuid(), key, item.index, received, stored, item.json, retries);
                    insert.executeUpdate();
                }
            }
            update("UPDATE meta SET latest=?", cursor);
            long through = cursor - limit;
            // Leave space for the next bounded message even with unusually large trait values.
            if (number("PRAGMA page_count") - number("PRAGMA freelist_count") >= MAX_PAGES - 2048) {
                long floor = number("SELECT floor FROM meta");
                through = Math.max(through, floor + (cursor - floor) / 10);
            }
            prune(through, now - age);
            return true;
        });
    }

    void expire(long cutoff, int limit) throws SQLException {
        checkFile();
        long excess = number("SELECT latest-floor FROM meta") - limit;
        if (excess > 0 || scalar("SELECT 1 FROM events WHERE stored<=? LIMIT 1", cutoff) != null) {
            transaction(() -> {
                prune(number("SELECT latest FROM meta") - limit, cutoff);
                return true;
            });
        }
    }

    private void prune(long excessThrough, long cutoff) throws SQLException {
        long expired = number("""
                SELECT coalesce((SELECT cursor FROM events WHERE stored<=?
                  ORDER BY stored DESC,cursor DESC LIMIT 1),0)
                """, cutoff);
        long through = Math.max(excessThrough, expired);
        if (through <= number("SELECT floor FROM meta")) {
            return;
        }
        // Evict whole messages. A retained sibling must never hide a partly evicted redelivery.
        long last = number("SELECT max(cursor) FROM events WHERE message=(SELECT message FROM events WHERE cursor=?)",
                through);
        String token = token(last);
        update("UPDATE meta SET floor=?,floor_token=?", last, token);
        update("DELETE FROM events WHERE cursor<=?", last);
    }

    String token(long cursor) throws SQLException {
        return scalar("SELECT token FROM events WHERE cursor=?", cursor);
    }

    List<Row> read(long after, long through, int limit) throws SQLException {
        try (var statement = db.prepareStatement("""
                SELECT cursor,token,item,received,report,retries FROM events
                WHERE cursor>? AND cursor<=? ORDER BY cursor LIMIT ?
                """)) {
            bind(statement, after, through, limit);
            List<Row> result = new ArrayList<>();
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    if (rows.getLong(1) != after + result.size() + 1) {
                        throw new SQLException("Missing occurrence");
                    }
                    result.add(new Row(rows.getLong(1), rows.getString(2), rows.getInt(3),
                            rows.getLong(4), rows.getString(5), rows.getInt(6)));
                }
            }
            if (result.size() != Math.min(limit, through - after)) {
                throw new SQLException("Short journal read");
            }
            return result;
        }
    }

    private boolean transaction(SqlAction operation) throws SQLException {
        checkFile();
        // journal_size_limit alone is not a hard WAL cap. No concurrent reader can pin a checkpoint.
        if (wal.toFile().length() > 2 * 1024 * 1024 && number("PRAGMA wal_checkpoint(TRUNCATE)") != 0) {
            throw new SQLException("Blocked WAL checkpoint");
        }
        execute("BEGIN IMMEDIATE");
        try {
            boolean result = operation.run();
            checkFile();
            execute("COMMIT");
            return result;
        } catch (SQLException | RuntimeException error) {
            try {
                execute("ROLLBACK");
            } catch (SQLException rollback) {
                // FULL may have rolled back automatically. Otherwise never reuse uncertain connection state.
                uncertain = !String.valueOf(rollback.getMessage()).contains("no transaction is active");
                error.addSuppressed(rollback);
            }
            throw error;
        }
    }

    long bytes() {
        return file.toFile().length() + wal.toFile().length() + file.resolveSibling("events.db-shm").toFile().length();
    }

    private static String uuid() {
        return UUID.randomUUID().toString();
    }

    @FunctionalInterface
    private interface SqlAction {
        boolean run() throws SQLException;
    }

    private void execute(String sql) throws SQLException {
        try (var statement = db.createStatement()) {
            statement.execute(sql);
        }
    }

    private static void bind(PreparedStatement statement, Object... args) throws SQLException {
        for (int i = 0; i < args.length; i++) {
            statement.setObject(i + 1, args[i]);
        }
    }

    private void update(String sql, Object... args) throws SQLException {
        try (var statement = db.prepareStatement(sql)) {
            bind(statement, args);
            statement.executeUpdate();
        }
    }

    private String scalar(String sql, Object... args) throws SQLException {
        try (var statement = db.prepareStatement(sql)) {
            bind(statement, args);
            try (var result = statement.executeQuery()) {
                return result.next() ? result.getString(1) : null;
            }
        }
    }

    private long number(String sql, Object... args) throws SQLException {
        return Long.parseLong(scalar(sql, args));
    }

    @Override
    public void close() throws SQLException, IOException {
        try {
            if (db != null) {
                db.close();
            }
        } finally {
            lock.close();
        }
    }
}
