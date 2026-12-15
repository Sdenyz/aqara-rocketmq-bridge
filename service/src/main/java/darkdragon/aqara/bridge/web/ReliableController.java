package darkdragon.aqara.bridge.web;

import com.fasterxml.jackson.annotation.JsonInclude;
import darkdragon.aqara.bridge.config.BridgeProperties;
import darkdragon.aqara.bridge.journal.Checkpoint;
import darkdragon.aqara.bridge.journal.EventJournal;
import darkdragon.aqara.bridge.model.HealthResponse;
import darkdragon.aqara.bridge.mq.RocketMqHealth;
import darkdragon.aqara.bridge.stream.EventBroadcaster;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@RestController
public class ReliableController {
    private final EventJournal journal;
    private final RocketMqHealth broker;
    private final HealthController legacy;
    private final EventBroadcaster state;
    private final AuthFilter auth;
    private final Duration interval;
    private final long heartbeatNanos;
    private final Set<Session> sessions = ConcurrentHashMap.newKeySet();
    private final AtomicLong sent = new AtomicLong();
    private final AtomicReference<Instant> lastSent = new AtomicReference<>();

    public ReliableController(EventJournal journal, RocketMqHealth broker, HealthController legacy,
                              EventBroadcaster state, AuthFilter auth, BridgeProperties config) {
        this.journal = journal;
        this.broker = broker;
        this.legacy = legacy;
        this.state = state;
        this.auth = auth;
        interval = Duration.ofMillis(config.getBatchIntervalMs());
        heartbeatNanos = Duration.ofSeconds(config.getHeartbeatIntervalSeconds()).toNanos();
    }

    public record Diagnostics(int version, HealthResponse bridge, EventJournal.Stats journal,
                              boolean connected, Instant lastBrokerResponse, long reconnects,
                              long parseFailures, long rejectedItems, Instant lastParseFailure,
                              boolean recoveryInProgress, boolean degraded, long legacyEvictions,
                              int subscribers, long refused, long maxSubscriberLag, long sentOccurrences,
                              Instant lastSentAt) {}

    @GetMapping("/v2/health")
    public Mono<Diagnostics> health() {
        return Mono.fromCallable(() -> {
            var stats = journal.stats();
            long lag = sessions.stream().mapToLong(s -> Math.max(0, stats.latest() - s.cursor)).max().orElse(0);
            boolean degraded = !broker.isStarted() || !journal.healthy();
            return new Diagnostics(2, legacy.health(), stats, broker.recentlyConnected(), broker.lastBrokerResponse(),
                    broker.reconnects(), broker.parseFailures(), broker.rejectedItems(), broker.lastParseFailure(),
                    (degraded && !broker.isFailed()) || sessions.stream().anyMatch(s -> s.cursor < s.cut),
                    degraded, state.evictions(), auth.subscribers(), auth.refused(), lag, sent.get(), lastSent.get());
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Frame(int version, EventJournal.Window journal, Long replayThrough, boolean brokerReady,
                        boolean recoveryRequired, String reason, String resumeFrom, List<EventJournal.Occurrence> events) {}

    @GetMapping(path = "/v2/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<Frame>> events(@RequestHeader HttpHeaders headers) {
        List<String> ids = headers.get("Last-Event-ID");
        String id = ids == null ? null : ids.size() == 1 ? ids.get(0) : "";
        return Flux.defer(() -> {
            Session session = new Session(id);
            sessions.add(session);
            // One demand-driven SQL page, no live sink or per-client backlog. Never block a Netty event loop.
            return Flux.<Integer>generate(sink -> sink.next(1))
                    .concatMap(unused -> session.next(), 0)
                    .doOnNext(session::emitted)
                    .takeUntil(frame -> "gap".equals(frame.event()))
                    .doFinally(signal -> sessions.remove(session));
        });
    }

    private final class Session {
        private String after;
        private volatile long cursor;
        private volatile long cut = -1;
        private long lastFrame = System.nanoTime();
        private boolean idle;
        private boolean ready;

        Session(String id) {
            after = id;
        }

        Mono<ServerSentEvent<Frame>> next() {
            Mono<ServerSentEvent<Frame>> fetch = Mono.fromCallable(this::fetch).subscribeOn(Schedulers.boundedElastic());
            return idle ? Mono.delay(interval).then(fetch) : fetch;
        }

        private ServerSentEvent<Frame> fetch() {
            boolean opening = cut < 0;
            var page = journal.read(after, opening ? null : cut);
            boolean wasReady = ready;
            ready = broker.isStarted();
            if (page.reason() != null) {
                return frame("gap", page, null, page.reason(), page.resumeFrom());
            }
            if (opening) {
                boolean bootstrap = after == null;
                after = page.resumeFrom();
                cursor = Checkpoint.parse(after).cursor();
                cut = page.window().latest();
                return frame("hello", page, null, bootstrap ? "bootstrap" : null, after);
            }
            idle = page.events().isEmpty();
            if (idle) {
                if (wasReady != ready || System.nanoTime() - lastFrame >= heartbeatNanos) {
                    return frame("heartbeat", page, null, null, null);
                }
                return null; // Mono.empty(), next read is delayed.
            }
            var last = page.events().get(page.events().size() - 1);
            after = last.checkpoint();
            return frame(last.cursor() <= cut ? "replay" : "live", page, after, null, null);
        }

        private void emitted(ServerSentEvent<Frame> frame) {
            var events = frame.data().events();
            if (events != null) {
                cursor = events.get(events.size() - 1).cursor();
                sent.addAndGet(events.size());
                lastSent.set(Instant.now());
            }
        }

        private ServerSentEvent<Frame> frame(String name, EventJournal.Page page, String id,
                                             String reason, String resume) {
            lastFrame = System.nanoTime();
            var data = new Frame(2, page.window(), cut < 0 ? null : cut, ready,
                    reason != null || !ready || !journal.healthy(), reason, resume, page.events().isEmpty() ? null : page.events());
            return ServerSentEvent.builder(data).event(name).id(id).build();
        }
    }
}
