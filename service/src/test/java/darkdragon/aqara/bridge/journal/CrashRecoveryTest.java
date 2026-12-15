package darkdragon.aqara.bridge.journal;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.sqlite.SQLiteConnection;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class CrashRecoveryTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void abruptExitBeforeOrAfterCommitAndBrokerRedelivery(boolean before, @TempDir Path dir) throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        var process = new ProcessBuilder(java, "-cp", System.getProperty("surefire.test.class.path",
                System.getProperty("java.class.path")), CrashRecoveryTest.class.getName(),
                dir.toString(), Boolean.toString(before)).redirectErrorStream(true).redirectOutput(dir.resolve("child.log").toFile()).start();
        try {
            assertThat(process.waitFor(15, TimeUnit.SECONDS)).isTrue();
            assertThat(process.exitValue()).isEqualTo(before ? 41 : 42);
        } finally {
            process.destroyForcibly();
        }
        try (var journal = new EventJournal(EventJournalTest.properties(dir), new ObjectMapper())) {
            assertThat(journal.stats().latest()).isEqualTo(before ? 1 : 2);
            assertThat(EventJournalTest.write(journal, 2)).isEqualTo(before);
            assertThat(journal.stats().retainedEvents()).isEqualTo(2);
        }
    }

    public static void main(String[] args) {
        var journal = new EventJournal(EventJournalTest.properties(Path.of(args[0])), new ObjectMapper());
        EventJournalTest.write(journal, 1);
        if (Boolean.parseBoolean(args[1])) {
            var db = (SQLiteConnection) ReflectionTestUtils.getField(
                    ReflectionTestUtils.getField(journal, "store"), "db");
            db.addUpdateListener((type, database, table, id) -> {
                if ("events".equals(table)) {
                    Runtime.getRuntime().halt(41);
                }
            });
        }
        EventJournalTest.write(journal, 2);
        Runtime.getRuntime().halt(42);
    }
}
