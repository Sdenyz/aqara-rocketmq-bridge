package darkdragon.aqara.bridge.journal;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;

import static darkdragon.aqara.bridge.journal.EventJournalTest.entry;
import static darkdragon.aqara.bridge.journal.EventJournalTest.properties;
import static darkdragon.aqara.bridge.journal.EventJournalTest.write;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JournalRecoveryTest {
    @TempDir Path parent;
    private final ObjectMapper mapper = new ObjectMapper();

    private Path original() { return parent.resolve("original"); }
    private Path target() { return parent.resolve("recovered"); }
    private EventJournal open(Path path) { return new EventJournal(properties(path), mapper); }
    private Connection connect(Path path) throws SQLException {
        return DriverManager.getConnection("jdbc:sqlite:" + path.resolve("events.db"));
    }

    private void replaceReport(long cursor, String report) throws Exception {
        try (var db = connect(original());
             var update = db.prepareStatement("UPDATE events SET report=? WHERE cursor=?")) {
            update.setString(1, report);
            update.setLong(2, cursor);
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private String projection(String value) {
        return """
                {"type":"resource_report","subjectId":"subject","resourceId":"r",
                 "time":14,"msgId":"msg","value":%s,"redacted":false}
                """.formatted(value);
    }

    private List<EventJournal.Entry> siblings() {
        return List.of(entry(0, "3.1.85", "1", 200), entry(1, "r", "old", 14),
                entry(2, "3.1.85", "0", 201), entry(3, "13.42.85", "secret", 202));
    }

    private String oldJournal(String value) throws Exception {
        String after;
        try (var journal = open(original())) {
            write(journal, 1);
            after = journal.read(journal.read(null, null).resumeFrom(), 1L).events().get(0).checkpoint();
            journal.append(new byte[]{22}, siblings(), 333, 2, false);
            write(journal, 3);
        }
        replaceReport(3, projection(value));
        return after;
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "\"\"", "\"\\n\\t\"", "\"\\u202f\\u0085\""})
    void blockedBeforeExpiryAndRebuiltAsIndependentStream(String value) throws Exception {
        String saved = oldJournal(value);
        try (var db = connect(original()); var sql = db.createStatement()) {
            sql.execute("UPDATE events SET stored=1");
        }
        try (var journal = open(original())) {
            assertThat(journal.isOpen()).isFalse();
            assertThat(journal.stats().invalidHistory()).isTrue();
            assertThat(journal.stats().writable()).isFalse();
            var gap = journal.read(saved, null);
            assertThat(gap.reason()).isEqualTo("journal_unavailable");
            assertThat(gap.resumeFrom()).isNull();
            assertThatThrownBy(() -> write(journal, 7)).isInstanceOf(EventJournal.CommitFailure.class);
        }
        byte[] before = Files.readAllBytes(original().resolve("events.db"));
        var review = JournalRecovery.run(original(), null, null);
        assertThat(review.blanks()).isOne();
        assertThat(review.valid()).isEqualTo(5);
        assertThat(JournalRecovery.run(original(), target(), review.receipt())).isEqualTo(review);
        assertThat(Files.readAllBytes(original().resolve("events.db"))).isEqualTo(before);

        String receipt;
        try (var journal = open(target())) {
            assertThat(journal.isOpen()).isTrue();
            assertThat(journal.stats().excludedInvalidOccurrences()).isOne();
            var gap = journal.read(saved, null);
            assertThat(gap.reason()).isEqualTo("wrong_stream");
            assertThat(Checkpoint.parse(gap.resumeFrom()).cursor()).isZero();
            assertThat(journal.read(gap.resumeFrom(), null).window().latest()).isEqualTo(5);
            var rows = journal.read(gap.resumeFrom(), 5L).events();
            assertThat(rows).extracting(EventJournal.Occurrence::cursor).containsExactly(1L, 2L, 3L, 4L, 5L);
            assertThat(rows).extracting(EventJournal.Occurrence::item).containsExactly(0, 0, 2, 3, 0);
            assertThat(rows).extracting(row -> row.event().value()).containsExactly("1", "1", "0", null, "1");
            assertThat(rows.get(3).event().redacted()).isTrue();
            assertThat(rows.get(2).receivedAt()).isEqualTo(333);
            assertThat(rows.get(2).retries()).isEqualTo(2);
            receipt = rows.get(0).checkpoint();
            assertThat(Checkpoint.parse(receipt).witness()).isNotEqualTo(Checkpoint.parse(saved).witness());
            var accepted = List.of(siblings().get(0), siblings().get(2), siblings().get(3));
            assertThat(journal.append(new byte[]{22}, accepted, 444, 3, true)).isFalse();
            assertThat(journal.stats().latest()).isEqualTo(5);
        }
        try (var reopened = open(target())) {
            assertThat(reopened.stats().excludedInvalidOccurrences()).isOne();
            var restart = reopened.read(receipt, null);
            assertThat(restart.reason()).isEqualTo("bridge_start");
            assertThat(Checkpoint.parse(restart.resumeFrom()).witness()).isEqualTo(Checkpoint.parse(receipt).witness());
            assertThat(reopened.read(restart.resumeFrom(), 5L).events()).hasSize(4);
        }
        var wrong = properties(target());
        wrong.setAppId("other");
        try (var journal = new EventJournal(wrong, mapper)) {
            assertThat(journal.isOpen()).isFalse();
        }
    }

    @Test
    void reviewRefusesActiveSourceStaleApprovalOrExistingOutput() throws Exception {
        try (var journal = open(original())) {
            write(journal, 1);
            assertThatThrownBy(() -> JournalRecovery.run(original(), null, null))
                    .isInstanceOf(OverlappingFileLockException.class);
        }
        var clean = JournalRecovery.run(original(), null, null);
        assertThatThrownBy(() -> JournalRecovery.run(original(), target(), clean.receipt()))
                .isInstanceOf(IOException.class);
        replaceReport(1, projection("null"));
        var reviewed = JournalRecovery.run(original(), null, null);
        replaceReport(1, projection("\"  \""));
        assertThatThrownBy(() -> JournalRecovery.run(original(), target(), reviewed.receipt()))
                .isInstanceOf(IOException.class);
        assertThat(target()).doesNotExist();
        var current = JournalRecovery.run(original(), null, null);
        Files.createDirectory(target());
        assertThatThrownBy(() -> JournalRecovery.run(original(), target(), current.receipt()))
                .isInstanceOf(IOException.class);
        assertThat(target()).isEmptyDirectory();
        assertThatThrownBy(() -> JournalRecovery.run(original(), original().resolve("bad"), current.receipt()))
                .isInstanceOf(IOException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{", "[]", "{\"value\":null}", "{\"type\":\"resource_report\"}"})
    void refusesUnknownCorruptionEvenBeyondFirstPage(String malformed) throws Exception {
        try (var journal = open(original())) {
            for (int i = 1; i <= 20; i++) {
                write(journal, i);
            }
        }
        replaceReport(18, projection("null"));
        replaceReport(20, malformed);
        try (var journal = open(original())) {
            assertThat(journal.isOpen()).isFalse();
            assertThat(journal.stats().invalidHistory()).isTrue();
        }
        assertThatThrownBy(() -> JournalRecovery.run(original(), null, null))
                .isInstanceOf(JournalReview.InvalidHistory.class);
        assertThat(target()).doesNotExist();
    }

    @Test
    void onlyKnownBlankShapeCanBeSeparated() {
        for (String bad : List.of(projection("0"), projection("true"), projection("null").replace("false", "true"),
                projection("null").replace("resource_report", "spec_report"),
                projection("null").replace("\"time\":14", "\"time\":\"14\""),
                projection("null").replace("\"time\":14", "\"time\":1,\"time\":14"),
                projection("null").replace("\"value\":null,", ""),
                projection("null").replace("\"value\":null", "\"value\":null,\"extra\":1"))) {
            assertThatThrownBy(() -> Report.decode(bad)).isNotInstanceOf(Report.BlankResource.class);
        }
    }

    @Test
    void abortInsideRebuildRollsBackAllCopiedSiblingsAndLeavesEvidence() throws Exception {
        oldJournal("null");
        var review = JournalRecovery.run(original(), null, null);
        try (var source = connect(original()); var destination = new JournalStore(target(), "a".repeat(64));
             var fault = connect(target()); var sql = fault.createStatement()) {
            sql.execute("CREATE TRIGGER fault BEFORE INSERT ON events WHEN NEW.cursor=3 "
                    + "BEGIN SELECT RAISE(ABORT,'fault'); END");
            assertThatThrownBy(() -> destination.importReviewed(source, review)).isInstanceOf(SQLException.class);
            assertThat(destination.bounds().latest()).isZero();
            assertThat(sql.executeQuery("SELECT count(*) FROM events").getInt(1)).isZero();
        }
        assertThat(JournalRecovery.run(original(), null, null)).isEqualTo(review);
    }

    @Test
    void runtimeInvalidProjectionFencesEntirePageAndStopsFurtherExpiry() throws Exception {
        try (var journal = open(original())) {
            write(journal, 1);
            write(journal, 2);
            String after = journal.read(null, null).resumeFrom();
            replaceReport(2, projection("null"));
            var page = journal.read(after, 2L);
            assertThat(page.events()).isEmpty();
            assertThat(page.reason()).isEqualTo("journal_unavailable");
            assertThat(page.resumeFrom()).isNull();
            assertThat(journal.stats().invalidHistory()).isTrue();
            assertThat(journal.isOpen()).isFalse();
            journal.expire();
        }
        assertThat(JournalRecovery.run(original(), null, null).blanks()).isOne();
    }

    @Test
    void bypassingParserCannotCommitOrPartiallyPublishInvalidReport() {
        try (var journal = open(original())) {
            for (String bad : new String[]{null, "", " ", "\u2007", "\u0085"}) {
                var rows = List.of(entry(0, "r", "valid", 2), entry(1, "r", bad, 3));
                assertThatThrownBy(() -> journal.append(new byte[]{1}, rows, 3, 0, false))
                        .isInstanceOf(EventJournal.CommitFailure.class);
                assertThat(journal.stats().latest()).isZero();
                assertThat(journal.healthy()).isFalse();
            }
        }
    }

    @Test
    void invalidV1RollsBackMigrationAndRebuildDefaultsRetriesWithoutChangingOriginal() throws Exception {
        oldJournal("null");
        try (var source = connect(original()); var statement = source.createStatement()) {
            statement.execute("ALTER TABLE events DROP COLUMN retries");
            statement.execute("DROP INDEX expiry");
            statement.execute("PRAGMA user_version=1");
        }
        try (var journal = open(original())) {
            assertThat(journal.stats().invalidHistory()).isTrue();
        }
        var review = JournalRecovery.run(original(), null, null);
        JournalRecovery.run(original(), target(), review.receipt());
        try (var source = connect(original()); var statement = source.createStatement()) {
            assertThat(statement.executeQuery("PRAGMA user_version").getInt(1)).isOne();
            assertThat(statement.executeQuery("SELECT count(*) FROM events").getInt(1)).isEqualTo(6);
        }
        try (var journal = open(target())) {
            var hello = journal.read(null, null);
            var page = journal.read(hello.resumeFrom(), hello.window().latest());
            assertThat(page.events()).hasSize(5).allMatch(row -> row.retries() == 0);
        }
    }

    @Test
    void allInvalidAfterRetentionProducesExplicitEmptyNewStream() throws Exception {
        var config = properties(original());
        config.setJournalMaxEvents(1);
        String saved;
        try (var journal = new EventJournal(config, mapper)) {
            write(journal, 1);
            saved = journal.read(journal.read(null, null).resumeFrom(), 1L).events().get(0).checkpoint();
            write(journal, 2);
        }
        replaceReport(2, projection("null"));
        var review = JournalRecovery.run(original(), null, null);
        assertThat(review.floor()).isOne();
        assertThat(review.valid()).isZero();
        JournalRecovery.run(original(), target(), review.receipt());
        try (var journal = open(target())) {
            var gap = journal.read(saved, null);
            assertThat(gap.reason()).isEqualTo("wrong_stream");
            assertThat(journal.stats().excludedInvalidOccurrences()).isOne();
            assertThat(journal.stats().latest()).isZero();
            assertThat(journal.read(gap.resumeFrom(), 0L).events()).isEmpty();
        }
    }
}
