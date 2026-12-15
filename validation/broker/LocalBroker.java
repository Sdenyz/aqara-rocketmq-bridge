import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.namesrv.NamesrvConfig;
import org.apache.rocketmq.namesrv.NamesrvController;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.store.config.MessageStoreConfig;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Disposable test only. Run inside a network-disabled container with a private /tmp. */
public class LocalBroker {
    private static final String TOPIC = "ha08local";
    private static final String NS = "127.0.0.1:9876";
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final String BODY = """
            {"msgType":"resource_report","msgId":"%s","data":[
             {"statusCode":0,"subjectId":"synthetic","resourceId":"3.1.85","value":"1","time":200},
             {"statusCode":0,"subjectId":"synthetic","resourceId":"3.1.85","value":"0","time":300}]}
            """;

    private static void expect(String field, int value) throws Exception {
        String latest = "";
        for (int i = 0; i < 240; i++) {
            try {
                var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:8383/v2/health"))
                        .timeout(Duration.ofSeconds(2)).header("Authorization", "Bearer local").build();
                latest = HTTP.send(request, HttpResponse.BodyHandlers.ofString()).body();
                if (latest.contains("\"" + field + "\":" + value + ",")) {
                    System.out.println("Checked " + field + "=" + value);
                    return;
                }
            } catch (java.net.ConnectException starting) {
                // Wait for the independent Spring JVM.
            }
            Thread.sleep(250);
        }
        throw new AssertionError(field + " expected " + value + " in " + latest);
    }

    private static void send(DefaultMQProducer producer, String id) throws Exception {
        producer.send(new Message(TOPIC, BODY.formatted(id).getBytes(StandardCharsets.UTF_8)));
    }

    public static void main(String[] args) {
        try {
            check();
            System.exit(0);
        } catch (Throwable failure) {
            failure.printStackTrace();
            System.exit(1);
        }
    }

    private static void check() throws Exception {
        System.setProperty("rocketmq.remoting.version", Integer.toString(org.apache.rocketmq.common.MQVersion.CURRENT_VERSION));
        var nsConfig = new NettyServerConfig();
        nsConfig.setListenPort(9876);
        var nameserver = new NamesrvController(new NamesrvConfig(), nsConfig);
        var config = new BrokerConfig();
        config.setBrokerIP1("127.0.0.1");
        config.setBrokerIP2("127.0.0.1");
        config.setNamesrvAddr(NS);
        var server = new NettyServerConfig();
        server.setListenPort(10911);
        var store = new MessageStoreConfig();
        store.setMappedFileSizeCommitLog(8 * 1024 * 1024);
        store.setMaxHashSlotNum(10000);
        store.setMaxIndexNum(100000);
        var broker = new BrokerController(config, server, new NettyClientConfig(), store);
        var producer = new DefaultMQProducer("local-producer");
        producer.setNamesrvAddr(NS);
        producer.setVipChannelEnabled(false);
        Process bridge = null;
        try {
            if (!nameserver.initialize()) throw new AssertionError("Nameserver initialization failed");
            nameserver.start();
            if (!broker.initialize()) throw new AssertionError("Broker initialization failed");
            broker.start();
            broker.getTopicConfigManager().updateTopicConfig(new org.apache.rocketmq.common.TopicConfig(TOPIC, 1, 1, 6));
            broker.registerBrokerAll(true, false, true);
            for (int i = 0; i < 60 && nameserver.getRouteInfoManager().pickupTopicRouteData(TOPIC) == null; i++) {
                Thread.sleep(250);
            }
            producer.start();
            send(producer, "first");
            var process = new ProcessBuilder("/java/bin/java", "-Xmx256m", "-jar", "/bridge.jar").inheritIO();
            process.environment().putAll(Map.of("APP_ID", TOPIC, "KEY_ID", "synthetic", "APP_KEY", "test-only",
                    "BRIDGE_TOKEN", "local", "MQ_NAMESRV_ADDR", NS, "SERVER_PORT", "8383",
                    "BRIDGE_PUBLIC_URL", "http://127.0.0.1:8383", "JOURNAL_DIRECTORY", "/tmp/local-journal"));
            bridge = process.start();
            expect("acceptedOccurrences", 2);
            send(producer, "first");
            expect("duplicateOccurrences", 2);
            try (var db = DriverManager.getConnection("jdbc:sqlite:/tmp/local-journal/events.db");
                 var sql = db.createStatement()) {
                sql.execute("CREATE TRIGGER fault BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'fault'); END");
                send(producer, "retry");
                expect("persistenceFailures", 1);
                sql.execute("DROP TRIGGER fault");
                expect("acceptedOccurrences", 4);
                if (sql.executeQuery("SELECT count(*) FROM events WHERE retries>0").getInt(1) != 2) {
                    throw new AssertionError("Expected two redelivered siblings");
                }
            }
            System.out.println("PASS real local RocketMQ retry");
        } catch (Throwable error) {
            error.printStackTrace();
            throw error;
        } finally {
            if (bridge != null) {
                bridge.destroy();
                if (!bridge.waitFor(10, TimeUnit.SECONDS)) bridge.destroyForcibly();
            }
            producer.shutdown();
            broker.shutdown();
            nameserver.shutdown();
        }
    }
}
