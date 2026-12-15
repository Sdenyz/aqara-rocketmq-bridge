package darkdragon.aqara.bridge.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import darkdragon.aqara.bridge.journal.EventJournal;
import darkdragon.aqara.bridge.model.AqaraEvent;
import darkdragon.aqara.bridge.mq.RocketMqHealth;
import darkdragon.aqara.bridge.stream.EventBroadcaster;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import reactor.test.StepVerifier;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "APP_ID=local", "KEY_ID=test", "APP_KEY=synthetic-secret", "BRIDGE_TOKEN=test-token",
        "ROCKETMQ_ENABLED=false", "BRIDGE_PUBLIC_URL=https://user:private@example.org/path?key=secret",
        "JOURNAL_DIRECTORY=target/web-${random.uuid}", "HEARTBEAT_INTERVAL_SECONDS=1", "BATCH_INTERVAL_MS=20"
})
@Timeout(20)
class ReliableStreamTest {
    @LocalServerPort int port;
    @Autowired EventJournal journal;
    @Autowired RocketMqHealth broker;
    @Autowired ObjectMapper mapper;
    @Autowired AuthFilter filter;
    @Autowired EventBroadcaster state;
    @Autowired ReliableController controller;
    private final HttpClient client = HttpClient.newHttpClient();

    private HttpResponse<java.io.InputStream> request(String path, boolean authorized, String after) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5));
        if (authorized) {
            builder.header("Authorization", "Bearer test-token");
        }
        if (after != null) {
            builder.header("Last-Event-ID", after);
        }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
    }

    private BufferedReader subscribe(String path, String after) throws Exception {
        var response = request(path, true, after);
        assertThat(response.statusCode()).isEqualTo(200);
        return new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8));
    }

    private String frame(BufferedReader stream) throws IOException {
        StringBuilder text = new StringBuilder();
        String line;
        while ((line = stream.readLine()) != null && !line.isEmpty()) {
            text.append(line).append('\n');
        }
        return text.toString();
    }

    private String id(String frame) {
        return frame.lines().filter(line -> line.startsWith("id:")).findFirst().orElseThrow().substring(3).trim();
    }

    private AqaraEvent event() {
        return new AqaraEvent("resource_report", "synthetic", "3.1.85", "1", 100,
                0, null, null, UUID.randomUUID().toString(), null);
    }

    private void push() {
        var event = event();
        journal.append(event.msgId().getBytes(StandardCharsets.UTF_8), List.of(new EventJournal.Entry(0, event)),
                System.currentTimeMillis(), 0, false);
    }

    @Test
    void replayCutDisconnectAndHeartbeatNeverCheckpointUnseenEvents() throws Exception {
        var initial = journal.read(null, null);
        String after = initial.resumeFrom();
        while (true) {
            var existing = journal.read(after, initial.window().latest());
            if (existing.events().isEmpty()) {
                break;
            }
            after = existing.events().get(existing.events().size() - 1).checkpoint();
        }
        push();
        String checkpoint;
        try (var stream = subscribe("/v2/events", after)) {
            assertThat(frame(stream)).contains("event:hello", "\"version\":2").doesNotContain("id:");
            assertThat(frame(stream)).contains("event:replay", "\"cursor\":" + (initial.window().latest() + 1));
            push();
            String live = frame(stream);
            assertThat(live).contains("event:live", "\"cursor\":" + (initial.window().latest() + 2));
            checkpoint = id(live);
            assertThat(frame(stream)).contains("event:heartbeat").doesNotContain("id:");
        }
        push();
        try (var stream = subscribe("/v2/events", checkpoint)) {
            assertThat(frame(stream)).contains("event:hello");
            assertThat(frame(stream)).contains("event:replay", "\"cursor\":" + (initial.window().latest() + 3));
            journal.gap("readiness_lost");
            assertThat(frame(stream)).contains("event:gap", "\"reason\":\"readiness_lost\"",
                    "\"recoveryRequired\":true").doesNotContain("id:");
            assertThat(stream.readLine()).isNull();
        }
        try (var invalid = subscribe("/v2/events", "123")) {
            assertThat(frame(invalid)).contains("event:gap", "invalid_cursor").doesNotContain("id:");
        }
    }

    @Test
    void bearerGuardCoversBothVersionsAndHealthIsRedacted() throws Exception {
        for (String path : List.of("/events", "/events;param=1", "/v2/events", "/v2/health", "/v2/%65vents")) {
            var response = request(path, false, null);
            try (var body = response.body()) {
                assertThat(response.statusCode()).as(path).isEqualTo(401);
                assertThat(body.readAllBytes()).isEmpty();
            }
        }
        broker.markError("synthetic-secret");
        broker.markMessageIgnored("test-token", "private-device");
        for (String path : List.of("/health", "/v2/health")) {
            var response = request(path, path.startsWith("/v2"), null);
            try (var body = response.body()) {
                String json = new String(body.readAllBytes(), StandardCharsets.UTF_8);
                assertThat(response.statusCode()).isEqualTo(200);
                assertThat(json).contains("https://example.org", "rocketmqStarted", "heartbeatIntervalSeconds")
                        .doesNotContain("private", "secret", "test-token", "user:");
                assertThat(mapper.readTree(json).has("journal")).isEqualTo(path.startsWith("/v2"));
            }
        }
    }

    @Test
    void dev7SnapshotThenLiveBatchKeepsLegacyFieldsAndTiming() throws Exception {
        state.publish(event());
        try (var stream = subscribe("/events", null)) {
            assertThat(frame(stream)).contains("event:snapshot", "\"type\":\"snapshot\"", "\"statusCode\":0");
            var next = event();
            state.publish(next);
            assertThat(frame(stream)).contains("event:batch", "\"type\":\"batch\"", next.msgId());
            assertThat(frame(stream)).contains("event:heartbeat");
        }
    }

    @Test
    void noDemandDoesNotDrainReplayAndConcurrentAppendsCrossTheCut() {
        var start = journal.read(null, null);
        var headers = new HttpHeaders();
        headers.set("Last-Event-ID", start.resumeFrom());
        if (start.window().latest() > 0) {
            var existing = journal.read(start.resumeFrom(), start.window().latest());
            headers.set("Last-Event-ID", existing.events().get(existing.events().size() - 1).checkpoint());
        }
        for (int i = 0; i < 20; i++) {
            push();
        }
        AtomicReference<Long> cut = new AtomicReference<>();
        StepVerifier.create(controller.events(headers), 1)
                .assertNext(hello -> cut.set(hello.data().replayThrough()))
                .then(this::push)
                .thenAwait(Duration.ofMillis(100))
                .then(() -> assertThat(controller.health().block().maxSubscriberLag()).isGreaterThanOrEqualTo(21L))
                .thenRequest(1)
                .assertNext(page -> assertThat(page.data().events()).hasSize(16))
                .thenRequest(1)
                .assertNext(page -> assertThat(page.data().events().get(page.data().events().size() - 1).cursor())
                        .isEqualTo(cut.get()))
                .thenRequest(1)
                .assertNext(page -> assertThat(page.event()).isEqualTo("live"))
                .thenCancel().verify(Duration.ofSeconds(5));
    }

    @Test
    void subscriberLimitSpansLegacyAndV2AndReleasesPermits() throws Exception {
        await().atMost(Duration.ofSeconds(4)).until(() -> filter.subscribers() == 0);
        var readers = new ArrayList<BufferedReader>();
        try {
            for (int i = 0; i < AuthFilter.MAX_SUBSCRIBERS; i++) {
                readers.add(subscribe(i % 2 == 0 ? "/events" : "/v2/events", null));
            }
            var denied = request("/v2/events", true, null);
            denied.body().close();
            assertThat(denied.statusCode()).isEqualTo(429);
            assertThat(filter.refused()).isPositive();
        } finally {
            for (var reader : readers) {
                reader.close();
            }
        }
        await().atMost(Duration.ofSeconds(4)).until(() -> filter.subscribers() == 0);
    }
}
