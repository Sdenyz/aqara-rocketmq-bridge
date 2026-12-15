package darkdragon.aqara.bridge.journal;

import com.sun.management.OperatingSystemMXBean;
import darkdragon.aqara.bridge.model.AqaraEvent;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Explicit Linux workload only. Run with mvn -Dtest=JournalBenchmark test. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "APP_ID=benchmark", "KEY_ID=test", "APP_KEY=synthetic", "BRIDGE_TOKEN=benchmark",
        "ROCKETMQ_ENABLED=false", "BRIDGE_PUBLIC_URL=http://localhost", "JOURNAL_DIRECTORY=target/bench-${random.uuid}"
})
class JournalBenchmark {
    @Autowired EventJournal journal;
    @LocalServerPort int port;
    private final HttpClient client = HttpClient.newHttpClient();
    private final OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private long start;
    private long cpu;
    private long written;

    private long proc(String name, String key) throws IOException {
        return Files.readAllLines(Path.of("/proc/self/" + name)).stream().filter(s -> s.startsWith(key + ":"))
                .mapToLong(s -> Long.parseLong(s.split("\\s+")[1])).findFirst().orElseThrow();
    }

    private void begin() throws IOException {
        written = proc("io", "write_bytes");
        cpu = os.getProcessCpuTime();
        start = System.nanoTime();
    }

    private void report(String name, long[] samples, int count) throws IOException {
        long duration = System.nanoTime() - start;
        long used = os.getProcessCpuTime() - cpu;
        long bytes = proc("io", "write_bytes") - written;
        Arrays.sort(samples);
        double[] percentiles = IntStream.of(50, 95, 99)
                .mapToDouble(p -> samples[(int) Math.ceil(samples.length * p / 100.0) - 1] / 1e6).toArray();
        System.out.printf(Locale.ROOT,
                "BENCH %s n=%d ms=%.3f/%.3f/%.3f rate=%.1f/s CPU=%.2f%% RSS_KiB=%d peak_KiB=%d bytes=%d writes=%d%n",
                name, count, percentiles[0], percentiles[1], percentiles[2], count * 1e9 / duration,
                100.0 * used / duration, proc("status", "VmRSS"), proc("status", "VmHWM"),
                journal.stats().journalBytes(), bytes);
    }

    private BufferedReader stream(String after) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v2/events"))
                .header("Authorization", "Bearer benchmark").header("Last-Event-ID", after)
                .timeout(Duration.ofSeconds(10)).build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);
        var input = new BufferedReader(new InputStreamReader(response.body()));
        assertThat(frame(input)).contains("event:hello");
        return input;
    }

    private String frame(BufferedReader input) throws IOException {
        String line;
        StringBuilder frame = new StringBuilder();
        while ((line = input.readLine()) != null && !line.isEmpty()) {
            frame.append(line);
        }
        return frame.toString();
    }

    private boolean append(int number) throws Exception {
        String message = "synthetic-" + number;
        int device = number % 12;
        String resource = switch (device) {
            case 8, 9 -> "1.1.85";
            case 10 -> "13.17.85";
            case 11 -> "14.3.111";
            default -> "3.1.85";
        };
        var event = new AqaraEvent("resource_report", "test-subject-" + device, resource,
                Integer.toString((number / 12) % 2), 1_700_000_000_000L + number, 0, null, null, message, null);
        var key = MessageDigest.getInstance("SHA-256").digest(message.getBytes(StandardCharsets.UTF_8));
        return journal.append(key, List.of(new EventJournal.Entry(0, event)), System.currentTimeMillis(), 0, false);
    }

    private void ingest(String name, int first, int count, boolean expected) throws Exception {
        long[] times = new long[count];
        begin();
        for (int i = 0; i < count; i++) {
            long before = System.nanoTime();
            boolean inserted = append(first + i);
            times[i] = System.nanoTime() - before;
            if (inserted != expected) {
                throw new AssertionError("Unexpected duplicate result");
            }
        }
        report(name, times, count);
    }

    @Test
    @Timeout(300)
    void measure() throws Exception {
        ingest("warmup", 0, 1000, true);
        String tail = null;
        for (var page = journal.read(null, null); ; ) {
            page = journal.read(tail == null ? page.resumeFrom() : tail, 1000L);
            if (page.events().isEmpty()) {
                break;
            }
            tail = page.events().get(page.events().size() - 1).checkpoint();
        }
        try (var input = stream(tail)) {
            long[] times = new long[100];
            begin();
            for (int i = 0; i < times.length; i++) {
                Thread.sleep(100 + i % 7 * 9L);
                long before = System.nanoTime();
                append(1000 + i);
                String event = frame(input);
                times[i] = System.nanoTime() - before;
                assertThat(event).contains("event:live", "\"cursor\":" + (1001 + i));
            }
            report("paced-http", times, times.length);
            begin();
            Thread.sleep(8000);
            report("idle-http", new long[]{0}, 0);
        }
        ingest("commit", 1100, 48_900, true);
        ingest("duplicates", 2000, 10_000, false);
        ingest("evict", 50_000, 5_000, true);
        String floor = journal.read(null, null).resumeFrom();
        long[] reads = new long[3125];
        String after = floor;
        begin();
        for (int i = 0; i < reads.length; i++) {
            long before = System.nanoTime();
            var page = journal.read(after, 55_000L);
            reads[i] = System.nanoTime() - before;
            after = page.events().get(15).checkpoint();
        }
        report("read16", reads, 50_000);
        for (int subscribers : new int[]{1, 4}) {
            var pool = Executors.newFixedThreadPool(subscribers);
            try {
                begin();
                var futures = IntStream.range(0, subscribers).mapToObj(n -> pool.submit(() -> {
                    var times = new long[3125];
                    try (var reader = stream(floor)) {
                        for (int i = 0; i < times.length; i++) {
                            long before = System.nanoTime();
                            String event = frame(reader);
                            times[i] = System.nanoTime() - before;
                            if (!event.contains("event:replay") || !event.contains("\"cursor\":" + (5016 + 16 * i))) {
                                throw new AssertionError("Replay did not reach expected cursor");
                            }
                        }
                    }
                    return times;
                })).toList();
                long[] samples = new long[3125 * subscribers];
                int offset = 0;
                for (Future<long[]> future : futures) {
                    System.arraycopy(future.get(), 0, samples, offset, 3125);
                    offset += 3125;
                }
                report("http" + subscribers, samples, 50_000 * subscribers);
            } finally {
                pool.shutdownNow();
            }
        }
    }
}
