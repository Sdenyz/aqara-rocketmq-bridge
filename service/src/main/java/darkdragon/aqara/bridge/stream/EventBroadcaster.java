package darkdragon.aqara.bridge.stream;

import darkdragon.aqara.bridge.model.AqaraEventBatch;
import darkdragon.aqara.bridge.model.AqaraEvent;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class EventBroadcaster {

    private static final int MAX_KEYS = 1024;
    private final AtomicLong evictions = new AtomicLong();

    private final Object stateLock = new Object();
    private final AtomicLong cursor = new AtomicLong();
    private final Map<EventKey, VersionedEvent> latestEvents = new LinkedHashMap<>();

    public void publish(AqaraEvent event) {
        if (isBlank(event.subjectId()) || isBlank(event.resourceId())) {
            return;
        }
        if (event.statusCode() != 0) {
            return;
        }
        if (event.time() < 0) {
            return;
        }

        synchronized (stateLock) {
            EventKey key = new EventKey(event.subjectId(), event.resourceId());
            VersionedEvent current = latestEvents.get(key);
            if (current != null && isOlder(event, current)) {
                return;
            }
            long nextCursor = cursor.incrementAndGet();
            long latestKnownTime = current == null ? 0L : current.latestKnownTime();
            if ("spec_report".equals(event.type())) {
                latestKnownTime = Math.max(latestKnownTime, event.time());
            }
            latestEvents.remove(key);
            if (latestEvents.size() >= MAX_KEYS) {
                latestEvents.remove(latestEvents.keySet().iterator().next());
                evictions.incrementAndGet();
            }
            latestEvents.put(
                    key,
                    new VersionedEvent(nextCursor, event, latestKnownTime)
            );
        }
    }

    public long evictions() {
        return evictions.get();
    }

    public AqaraEventBatch snapshot() {
        synchronized (stateLock) {
            long snapshotCursor = cursor.get();
            List<AqaraEvent> events = latestEvents.values().stream()
                    .filter(versionedEvent -> versionedEvent.cursor() <= snapshotCursor)
                    .sorted(Comparator.comparingLong(VersionedEvent::cursor))
                    .map(VersionedEvent::event)
                    .toList();
            return new AqaraEventBatch("snapshot", snapshotCursor, events);
        }
    }

    public Optional<AqaraEventBatch> batchSince(long lastCursor) {
        synchronized (stateLock) {
            long batchCursor = cursor.get();
            if (batchCursor <= lastCursor) {
                return Optional.empty();
            }

            List<AqaraEvent> events = latestEvents.values().stream()
                    .filter(versionedEvent -> versionedEvent.cursor() > lastCursor && versionedEvent.cursor() <= batchCursor)
                    .sorted(Comparator.comparingLong(VersionedEvent::cursor))
                    .map(VersionedEvent::event)
                    .toList();

            if (events.isEmpty()) {
                return Optional.empty();
            }

            return Optional.of(new AqaraEventBatch("batch", batchCursor, events));
        }
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private boolean isOlder(AqaraEvent candidate, VersionedEvent current) {
        return "spec_report".equals(candidate.type())
                && candidate.time() > 0
                && current.latestKnownTime() > 0
                && candidate.time() < current.latestKnownTime();
    }

    private record EventKey(String subjectId, String resourceId) {
    }

    private record VersionedEvent(long cursor, AqaraEvent event, long latestKnownTime) {
    }
}
