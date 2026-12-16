package darkdragon.aqara.bridge.journal;

import org.sqlite.SQLiteConfig;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.SQLException;

/** Offline only. Never export a payload, secret, witness or owner to the console. */
public final class JournalRecovery {
    private JournalRecovery() {}

    public static void main(String[] args) {
        boolean inspect = args.length == 2 && "inspect".equals(args[0]);
        boolean rebuild = args.length == 5 && "rebuild".equals(args[0]) && "--accept-incomplete".equals(args[3]);
        if (!inspect && !rebuild) {
            System.err.println("Usage: inspect SOURCE | rebuild SOURCE NEW_DIRECTORY --accept-incomplete REVIEW_DIGEST");
            System.exit(2);
        }
        try {
            JournalReview review = run(Path.of(args[1]), rebuild ? Path.of(args[2]) : null, rebuild ? args[4] : null);
            System.out.printf("previously_evicted=%d valid=%d invalid_resource_values=%d%n",
                    review.floor(), review.valid(), review.blanks());
            if (inspect) {
                System.out.println("review_digest=" + review.receipt());
            }
            System.out.println("previously_excluded=" + review.excluded());
            if (review.blanks() > 0 || review.excluded() > 0) {
                System.out.println("INCOMPLETE COVERAGE. Preserve source and incidents. Review before activation.");
            }
            if (rebuild) {
                System.out.println("New stream created. Verify replay before any recovery decision.");
            }
        } catch (Exception failure) {
            System.err.println("Journal review or rebuild failed. Preserve all copies. Do not activate any output.");
            System.exit(1);
        }
    }

    static JournalReview run(Path source, Path destination, String receipt) throws IOException, SQLException {
        source = source.toAbsolutePath().normalize();
        JournalStore.checkDirectory(source, false);
        Path file = source.resolve("events.db");
        Path marker = source.resolve("journal.lock");
        if (!Files.isRegularFile(file) || !Files.isRegularFile(marker)) {
            throw new IOException("Missing cold journal");
        }
        var config = new SQLiteConfig();
        config.setReadOnly(true);
        try (var channel = FileChannel.open(marker, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
             var lock = channel.tryLock()) {
            if (lock == null) {
                throw new IOException("Journal in use");
            }
            try (var db = config.createConnection("jdbc:sqlite:" + file);
                 var sql = db.createStatement()) {
                sql.execute("PRAGMA trusted_schema=OFF");
                sql.execute("PRAGMA query_only=ON");
                sql.execute("BEGIN");
                try (var check = sql.executeQuery("PRAGMA quick_check")) {
                    if (!check.next() || !"ok".equals(check.getString(1))) {
                        throw new SQLException("Integrity check failed");
                    }
                }
                JournalReview review = JournalReview.scan(db, null);
                if (destination != null) {
                    if (review.blanks() == 0 || !review.receipt().equals(receipt)) {
                        throw new IOException("No matching approved defect");
                    }
                    String owner;
                    try (var row = sql.executeQuery("SELECT owner FROM meta WHERE id=1")) {
                        if (!row.next()) {
                            throw new SQLException("Missing owner");
                        }
                        owner = row.getString(1);
                    }
                    rebuild(db, review, owner, source, destination.toAbsolutePath().normalize());
                }
                return review;
            }
        }
    }

    private static void rebuild(Connection source, JournalReview review, String owner, Path original, Path target)
            throws IOException, SQLException {
        Path parent = target.getParent();
        if (parent == null || target.toString().contains("?") || parent.toRealPath().startsWith(original.toRealPath())
                || Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Use a new destination outside the source");
        }
        // Failure may leave a private staging directory. Never promote or reuse it.
        Path stage = Files.createTempDirectory(parent, ".journal-review-",
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        try (var fresh = new JournalStore(stage, owner)) {
            fresh.importReviewed(source, review);
        }
        try (var directory = FileChannel.open(stage, StandardOpenOption.READ)) {
            directory.force(true);
        }
        Files.move(stage, target, StandardCopyOption.ATOMIC_MOVE);
        try (var directory = FileChannel.open(parent, StandardOpenOption.READ)) {
            directory.force(true);
        }
    }
}
