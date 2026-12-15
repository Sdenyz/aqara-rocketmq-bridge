package darkdragon.aqara.bridge.journal;

import com.fasterxml.jackson.databind.ObjectMapper;
import darkdragon.aqara.bridge.config.BridgeProperties;
import darkdragon.aqara.bridge.model.AqaraEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventJournalTest {
    @TempDir Path dir;

    static BridgeProperties properties(Path dir) {
        var config = new BridgeProperties();
        config.setAppId("test");
        config.setKeyId("key");
        config.setJournalDirectory(dir.toString());
        return config;
    }

    EventJournal open() {
        return new EventJournal(properties(dir), new ObjectMapper());
    }

    static EventJournal.Entry entry(int i, String resource, String value, long time) {
        return new EventJournal.Entry(i, new AqaraEvent("resource_report", "subject", resource, value, time, 0,
                null, "private-attachment", "msg", "private-account"));
    }

    static boolean write(EventJournal journal, int number) {
        return journal.append(Integer.toString(number).getBytes(), List.of(entry(0, "3.1.85", "1", 21)), 35, 0, false);
    }

    Connection connect() throws Exception {
        return DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("events.db"));
    }

    @Test
    void orderedSiblingsAndDuplicatesSurviveRestartWithPrivateFieldsRemoved() throws Exception {
        var entries = List.of(entry(0, "3.1.85", "1", 100), entry(1, "3.1.85", "0", 200),
                entry(2, "3.1.85", "1", 50), entry(4, "13.42.85", "credential-value", 400));
        String checkpoint;
        try (var journal = open()) {
            assertThat(journal.healthy()).isTrue();
            assertThat(journal.append(new byte[]{1}, entries, 456, 0, false)).isTrue();
            var hello = journal.read(null, null);
            var page = journal.read(hello.resumeFrom(), hello.window().latest());
            assertThat(page.events()).extracting(e -> e.event().value()).containsExactly("1", "0", "1", null);
            assertThat(page.events()).extracting(EventJournal.Occurrence::item).containsExactly(0, 1, 2, 4);
            assertThat(page.events().get(3).event().redacted()).isTrue();
            assertThat(page.events().get(2).receivedAt()).isEqualTo(456);
            checkpoint = page.events().get(1).checkpoint();
        }
        assertThat(new String(Files.readAllBytes(dir.resolve("events.db"))))
                .doesNotContain("credential-value", "private-account", "private-attachment");
        try (var journal = open()) {
            assertThat(journal.append(new byte[]{1}, entries, 999, 1, false)).isFalse();
            assertThat(journal.stats().duplicateOccurrences()).isEqualTo(4);
            assertThat(write(journal, 2)).isTrue();
            var gap = journal.read(checkpoint, null);
            assertThat(gap.reason()).isEqualTo("bridge_start");
            var replay = journal.read(gap.resumeFrom(), gap.window().latest());
            assertThat(replay.events()).extracting(EventJournal.Occurrence::cursor).containsExactly(3L, 4L, 5L);
        }
    }

    @Test
    void pruningDoesNotSplitAMessageOrLoseTheBoundaryToken() {
        var config = properties(dir);
        config.setJournalMaxEvents(2);
        try (var journal = new EventJournal(config, new ObjectMapper())) {
            String initial = journal.read(null, null).resumeFrom();
            journal.append(new byte[]{1}, List.of(entry(0, "r", "v", 3), entry(1, "r", "v", 3)), 3, 0, false);
            String saved = journal.read(initial, 2L).events().get(1).checkpoint();
            write(journal, 2);
            assertThat(journal.stats().evictedOccurrences()).isEqualTo(2);
            assertThat(journal.read(initial, 2L).reason()).isEqualTo("retention");
            assertThat(journal.read(null, null).reason()).isEqualTo("retention");
            assertThat(journal.read(saved, 2L).events()).singleElement()
                    .extracting(EventJournal.Occurrence::cursor).isEqualTo(3L);
        }
    }

    @Test
    void ageLimitAlsoAppliesWithoutTrafficAndHighWaterSurvivesEmptyJournal() {
        try (var journal = new EventJournal(properties(dir), new ObjectMapper(), Clock.fixed(Instant.EPOCH, ZoneOffset.UTC))) {
            write(journal, 1);
        }
        try (var journal = open()) {
            assertThat(journal.stats().retainedEvents()).isZero();
            assertThat(journal.read(null, null).reason()).isEqualTo("retention");
            write(journal, 2);
            assertThat(journal.stats().latest()).isEqualTo(2);
        }
    }

    @Test
    void liveFileRemovalCannotBeAcknowledgedOrReplayedFromAnOrphanedHandle() throws Exception {
        try (var journal = open()) {
            write(journal, 1);
            var hello = journal.read(null, null);
            Files.move(dir.resolve("events.db"), dir.resolve("moved.db"));
            assertThatThrownBy(() -> write(journal, 2)).isInstanceOf(EventJournal.CommitFailure.class);
            assertThat(journal.read(hello.resumeFrom(), 1L).reason()).isEqualTo("journal_unavailable");
        }
    }

    @Test
    void restoredBackupCanRegrowToSameCursorButCannotReuseItsWitness() throws Exception {
        Path file = dir.resolve("events.db");
        Path backup = dir.resolve("backup");
        try (var journal = open()) {
            write(journal, 1);
        }
        Files.copy(file, backup);
        String checkpoint;
        try (var journal = open()) {
            write(journal, 2);
            checkpoint = journal.read(journal.read(null, null).resumeFrom(), 2L).events().get(1).checkpoint();
        }
        Files.copy(backup, file, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        try (var journal = open()) {
            assertThat(journal.read(checkpoint, null).reason()).isEqualTo("future_cursor");
            write(journal, 3);
            assertThat(journal.read(checkpoint, null).reason()).isEqualTo("history_changed");
            assertThat(journal.read("NaN", null).reason()).isEqualTo("invalid_cursor");
        }
        try (var replacement = new EventJournal(properties(dir.resolve("replacement")), new ObjectMapper())) {
            assertThat(replacement.read(checkpoint, null).reason()).isEqualTo("wrong_stream");
        }
    }

    @Test
    void refusesUnknownVersionWrongAccountConcurrentUseMissingFileAndCorruption() throws Exception {
        try (var journal = open(); var second = open()) {
            assertThat(second.isOpen()).isFalse();
            write(journal, 1);
        }
        var other = properties(dir);
        other.setKeyId("different");
        try (var journal = new EventJournal(other, new ObjectMapper())) {
            assertThat(journal.isOpen()).isFalse();
        }
        try (var db = connect()) {
            db.createStatement().execute("PRAGMA user_version=99");
        }
        try (var journal = open()) {
            assertThat(journal.isOpen()).isFalse();
            assertThat(journal.read(null, null).reason()).isEqualTo("journal_unavailable");
        }
        try (var db = connect()) {
            assertThat(db.createStatement().executeQuery("SELECT count(*) FROM events").getInt(1)).isOne();
        }
        Path file = dir.resolve("events.db");
        Files.writeString(file, "not a database");
        assertThat(open().isOpen()).isFalse();
        assertThat(Files.readString(file)).isEqualTo("not a database");
        Files.move(file, dir.resolve("quarantine"));
        assertThat(open().isOpen()).isFalse();
        assertThat(file).doesNotExist();
    }

    @Test
    void failedMigrationRollsBackAndV1CanThenBeUpgraded() throws Exception {
        try (var journal = open()) {
            write(journal, 1);
        }
        try (var db = connect(); var sql = db.createStatement()) {
            sql.execute("ALTER TABLE events DROP COLUMN retries");
            sql.execute("PRAGMA user_version=1");
            // Existing index collides after ALTER TABLE during migration.
        }
        assertThat(open().isOpen()).isFalse();
        try (var db = connect(); var sql = db.createStatement()) {
            assertThat(sql.executeQuery("PRAGMA user_version").getInt(1)).isOne();
            assertThat(sql.executeQuery("SELECT count(*) FROM pragma_table_info('events') WHERE name='retries'")
                    .getInt(1)).isZero();
            sql.execute("DROP INDEX expiry");
        }
        try (var journal = open()) {
            assertThat(journal.stats().retainedEvents()).isOne();
            assertThat(write(journal, 1)).isFalse();
        }
    }

    @Test
    void secondInsertFailureRollsBackFirstAndAllowsRetry() throws Exception {
        try (var journal = open(); var db = connect(); var sql = db.createStatement()) {
            sql.execute("CREATE TRIGGER fault BEFORE INSERT ON events WHEN NEW.item=1 BEGIN SELECT RAISE(ABORT,'fault'); END");
            var entries = List.of(entry(0, "r", "a", 1), entry(1, "r", "b", 1));
            assertThatThrownBy(() -> journal.append(new byte[]{0}, entries, 1, 0, false))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(sql.executeQuery("SELECT count(*) FROM events").getInt(1)).isZero();
            assertThat(journal.stats().persistenceFailures()).isOne();
            sql.execute("DROP TRIGGER fault");
            journal.append(new byte[]{0}, entries, 1, 1, false);
            assertThat(journal.stats().latest()).isEqualTo(2);
            assertThat(journal.healthy()).isTrue();
        }
    }

    @Test
    void pressureTrimsLargeReportsBeforeReachingThePageLimit() throws Exception {
        try (var journal = open()) {
            String boundary = journal.read(null, null).resumeFrom();
            var items = new ArrayList<EventJournal.Entry>();
            for (int i = 0; i < 48; i++) {
                items.add(entry(i, "r", "x".repeat(3600), 1));
            }
            for (int i = 0; i < 320; i++) {
                journal.append(Integer.toString(i).getBytes(), items, i, 0, false);
            }
            assertThat(journal.stats().latest()).isEqualTo(15_360);
            assertThat(journal.stats().evictedOccurrences()).isPositive();
            assertThat(journal.read(boundary, null).reason()).isEqualTo("retention");
            assertThat(Files.size(dir.resolve("events.db"))).isLessThanOrEqualTo(64L * 1024 * 1024);
        }
    }

    @Test
    void sharedDirectoryIsRefusedWithoutChangingItsPermissions() throws Exception {
        var permissions = java.nio.file.attribute.PosixFilePermissions.fromString("rwxr-x---");
        Files.setPosixFilePermissions(dir, permissions);
        assertThat(open().isOpen()).isFalse();
        assertThat(Files.getPosixFilePermissions(dir)).isEqualTo(permissions);
        assertThat(dir.resolve("events.db")).doesNotExist();
    }

    @Test
    void actualSqliteFullLeavesCommittedPrefixReplayable() throws Exception {
        try (var journal = open()) {
            write(journal, 1);
            var db = (Connection) org.springframework.test.util.ReflectionTestUtils.getField(
                    org.springframework.test.util.ReflectionTestUtils.getField(journal, "store"), "db");
            try (var sql = db.createStatement()) {
                int pages = sql.executeQuery("PRAGMA page_count").getInt(1);
                sql.execute("PRAGMA max_page_count=" + pages);
            }
            var items = new ArrayList<EventJournal.Entry>();
            for (int i = 0; i < 32; i++) {
                items.add(entry(i, "r", "x".repeat(2048), 1));
            }
            assertThatThrownBy(() -> journal.append(new byte[]{2}, items, 2, 0, false))
                    .hasStackTraceContaining("SQLITE_FULL");
            assertThat(journal.healthy()).isFalse();
            assertThat(journal.read(null, null).window().latest()).isOne();
        }
    }

    @Test
    void concurrentReadersCrossTheReplayCutWithoutHoles() throws Exception {
        try (var journal = open()) {
            for (int i = 0; i < 31; i++) {
                write(journal, i);
            }
            var start = journal.read(null, null);
            var pool = Executors.newFixedThreadPool(3);
            try {
                var reader = (java.util.concurrent.Callable<Long>) () -> {
                    String after = start.resumeFrom();
                    long next = 1;
                    while (next <= 200 && !Thread.currentThread().isInterrupted()) {
                        var page = journal.read(after, start.window().latest());
                        assertThat(page.reason()).isNull();
                        assertThat(page.events()).hasSizeLessThanOrEqualTo(EventJournal.PAGE_SIZE);
                        for (var event : page.events()) {
                            assertThat(event.cursor()).isEqualTo(next++);
                            after = event.checkpoint();
                        }
                        if (page.events().isEmpty()) {
                            Thread.sleep(1);
                        }
                    }
                    return next;
                };
                var first = pool.submit(reader);
                var second = pool.submit(reader);
                for (int i = 31; i < 200; i++) {
                    write(journal, i);
                }
                assertThat(first.get(10, TimeUnit.SECONDS)).isEqualTo(201L);
                assertThat(second.get(10, TimeUnit.SECONDS)).isEqualTo(201L);
            } finally {
                pool.shutdownNow();
            }
        }
    }
}
