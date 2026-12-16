package darkdragon.aqara.bridge.journal;

import com.fasterxml.jackson.databind.ObjectMapper;
import darkdragon.aqara.bridge.config.BridgeProperties;
import darkdragon.aqara.bridge.model.AqaraEvent;
import jakarta.annotation.PreDestroy;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

@Component
public class EventJournal implements AutoCloseable {
    public static final int PAGE_SIZE = 16;
    private final ObjectMapper json;
    private final Clock clock;
    private final int maxEvents;
    private final long ageMillis;
    private volatile JournalStore store;
    private JournalStore.Bounds bounds;
    private String generation = UUID.randomUUID().toString();
    private String lastGap = "bridge_start";
    private boolean invalidHistory;
    private volatile boolean writeFailed;
    private volatile boolean readFailed;
    private long committedMessages;
    private long acceptedOccurrences;
    private long duplicateOccurrences;
    private long persistenceFailures;
    private long gapDetections;
    private long resumeFailures;
    private Instant lastCommitAt;
    private Instant lastFailureAt;
    private Instant lastGapAt;

    public static final class CommitFailure extends IllegalStateException {
        CommitFailure(Throwable cause) {
            super("Journal commit failed", cause);
        }
    }

    public record Entry(int item, AqaraEvent event) {}
    public record Occurrence(long cursor, String checkpoint, int item, long receivedAt, int retries, Report event) {}
    public record Window(String streamId, String generation, long oldest, long latest) {}
    public record Page(Window window, String reason, String resumeFrom, List<Occurrence> events) {}
    public record Stats(boolean available, boolean writable, long committedMessages, long acceptedOccurrences,
                        long duplicateOccurrences, long persistenceFailures, long retainedEvents, long journalBytes,
                        long oldest, long latest, long evictedOccurrences, long gapDetections, long resumeFailures,
                        String lastGap, Instant lastGapAt, Instant lastCommitAt, Instant lastFailureAt,
                        boolean invalidHistory, long excludedInvalidOccurrences) {}

    @Autowired
    public EventJournal(BridgeProperties properties, ObjectMapper json) {
        this(properties, json, Clock.systemUTC());
    }

    EventJournal(BridgeProperties properties, ObjectMapper json, Clock clock) {
        this.json = json;
        this.clock = clock;
        maxEvents = properties.getJournalMaxEvents();
        ageMillis = Duration.ofDays(properties.getJournalDays()).toMillis();
        String scope = String.join("\0", properties.getAppId(), properties.getKeyId(), properties.getMqNamesrvAddr());
        try {
            String owner = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(scope.getBytes(StandardCharsets.UTF_8)));
            store = new JournalStore(Path.of(properties.getJournalDirectory()), owner);
            store.expire(clock.millis() - ageMillis, maxEvents);
            bounds = store.bounds();
        } catch (JournalReview.InvalidHistory error) {
            blockInvalidHistory();
        } catch (SQLException | IOException | RuntimeException | NoSuchAlgorithmException | LinkageError error) {
            close();
            failure(true);
            LoggerFactory.getLogger(getClass()).error("Cannot open journal. Check storage, schema and account binding");
        }
    }

    private void blockInvalidHistory() {
        invalidHistory = true;
        close();
        failure(true);
        LoggerFactory.getLogger(getClass()).error(
                "Invalid retained journal data. Stop the bridge and inspect a cold copy with JournalRecovery");
    }

    public synchronized boolean isOpen() {
        return store != null;
    }

    public boolean healthy() {
        return store != null && !readFailed && !writeFailed;
    }

    /** The generation also fences interruptions that could not themselves be written to a failed disk. */
    public synchronized void gap(String reason) {
        generation = UUID.randomUUID().toString();
        lastGap = reason;
        lastGapAt = clock.instant();
        gapDetections++;
    }

    private void failure(boolean write) {
        if (write) {
            writeFailed = true;
        } else {
            readFailed = true;
        }
        persistenceFailures++;
        lastFailureAt = clock.instant();
        gap("journal_failure");
    }

    /** Returns false for an already committed message. Throws on any uncertain outcome. */
    public synchronized boolean append(byte[] key, List<Entry> entries, long receivedAt, int retries, boolean partial) {
        try {
            if (store == null || entries.isEmpty() || entries.size() > maxEvents || receivedAt < 0 || retries < 0) {
                throw new SQLException("Journal unavailable or message out of bounds");
            }
            List<JournalStore.Item> items = new ArrayList<>(entries.size());
            for (Entry entry : entries) {
                if (entry.item < 0 || entry.item > 255 || entry.event.statusCode() != 0) {
                    throw new IllegalArgumentException("Invalid occurrence");
                }
                items.add(new JournalStore.Item(entry.item, json.writeValueAsString(Report.from(entry.event))));
            }
            boolean inserted = store.append(key, items, receivedAt, retries, clock.millis(), ageMillis, maxEvents);
            bounds = store.bounds();
            if (!inserted) {
                duplicateOccurrences += entries.size();
                return false;
            }
            if (partial) {
                gap("partial_message");
            }
            writeFailed = false;
            committedMessages++;
            acceptedOccurrences += entries.size();
            lastCommitAt = clock.instant();
            return true;
        } catch (SQLException | IOException | RuntimeException error) {
            failure(true);
            throw new CommitFailure(error);
        }
    }

    @Scheduled(fixedDelay = 60_000)
    public synchronized void expire() {
        if (store == null) {
            return;
        }
        try {
            store.expire(clock.millis() - ageMillis, maxEvents);
            bounds = store.bounds();
        } catch (SQLException | RuntimeException error) {
            failure(true);
        }
    }

    private String checkpoint(long cursor, String witness) {
        return new Checkpoint(bounds.stream(), generation, cursor, witness).encode();
    }

    private Window window() {
        return bounds == null ? null : new Window(bounds.stream(), generation, bounds.floor() + 1, bounds.latest());
    }

    private Page reject(String reason, String resumeFrom) {
        resumeFailures++;
        return new Page(window(), reason, resumeFrom, List.of());
    }

    /** Null replayThrough opens a session. Every subsequent page validates the preceding boundary again. */
    public synchronized Page read(String id, Long replayThrough) {
        if (store == null) {
            return reject("journal_unavailable", null);
        }
        try {
            store.checkFile();
            if (replayThrough == null) {
                store.expire(clock.millis() - ageMillis, maxEvents);
                bounds = store.bounds();
            }
            String floor = checkpoint(bounds.floor(), bounds.floorToken());
            Checkpoint after;
            try {
                after = Checkpoint.parse(id == null ? floor : id);
            } catch (IllegalArgumentException invalid) {
                return reject("invalid_cursor", floor);
            }
            if (!bounds.stream().equals(after.stream())) {
                return reject("wrong_stream", floor);
            }
            if (after.cursor() > bounds.latest()) {
                return reject("future_cursor", floor);
            }
            if (after.cursor() < bounds.floor() || (id == null && bounds.floor() > 0)) {
                return reject("retention", floor);
            }
            String witness = after.cursor() == bounds.floor() ? bounds.floorToken() : store.token(after.cursor());
            if (!after.witness().equals(witness)) {
                return reject("history_changed", floor);
            }
            if (!generation.equals(after.generation())) {
                return reject(lastGap, checkpoint(after.cursor(), witness));
            }
            readFailed = false;
            if (replayThrough == null || bounds.latest() == after.cursor()) {
                return new Page(window(), null, after.encode(), List.of());
            }
            long end = after.cursor() < replayThrough ? replayThrough : bounds.latest();
            List<Occurrence> result = new ArrayList<>();
            for (var row : store.read(after.cursor(), end, PAGE_SIZE)) {
                result.add(new Occurrence(row.cursor(), checkpoint(row.cursor(), row.token()), row.item(),
                        row.received(), row.retries(), JournalReview.decode(row.json())));
            }
            return new Page(window(), null, after.encode(), List.copyOf(result));
        } catch (JournalReview.InvalidHistory error) {
            blockInvalidHistory();
            return reject("journal_unavailable", null);
        } catch (SQLException | RuntimeException error) {
            failure(false);
            return reject("journal_unavailable", null);
        }
    }

    public synchronized Stats stats() {
        long floor = bounds == null ? 0 : bounds.floor();
        long latest = bounds == null ? 0 : bounds.latest();
        return new Stats(store != null && !readFailed, store != null && !writeFailed, committedMessages,
                acceptedOccurrences, duplicateOccurrences, persistenceFailures, latest - floor,
                store == null ? 0 : store.bytes(), floor + 1, latest, floor, gapDetections, resumeFailures,
                lastGap, lastGapAt, lastCommitAt, lastFailureAt, invalidHistory,
                store == null ? 0 : store.excluded());
    }

    @Override
    @PreDestroy
    public synchronized void close() {
        if (store != null) {
            try {
                store.close();
            } catch (IOException | SQLException error) {
                failure(true);
            } finally {
                store = null;
            }
        }
    }
}
