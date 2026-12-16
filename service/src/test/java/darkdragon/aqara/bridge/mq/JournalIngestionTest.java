package darkdragon.aqara.bridge.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import darkdragon.aqara.bridge.config.BridgeProperties;
import darkdragon.aqara.bridge.journal.EventJournal;
import darkdragon.aqara.bridge.stream.EventBroadcaster;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageAccessor;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.scheduling.TaskScheduler;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.List;

import static org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
import static org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus.RECONSUME_LATER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(OutputCaptureExtension.class)
class JournalIngestionTest {
    @TempDir Path dir;
    private final RocketMqHealth health = new RocketMqHealth();
    private final EventBroadcaster state = new EventBroadcaster();
    private EventJournal journal;
    private MessageListenerConcurrently listener;

    @BeforeEach
    void setUp() throws Exception {
        var properties = new BridgeProperties();
        properties.setAppId("local");
        properties.setAppKey("synthetic");
        properties.setKeyId("test");
        properties.setJournalDirectory(dir.toString());
        var mapper = new ObjectMapper();
        journal = new EventJournal(properties, mapper);
        var factory = mock(RocketMqConsumerFactory.class);
        var client = mock(DefaultMQPushConsumer.class);
        when(factory.create(eq("local"), any())).thenReturn(client);
        when(factory.readiness(client, "local")).thenReturn(new RocketMqConsumerFactory.ConsumerReadiness(true, 1));
        new AqaraRocketMqConsumer(properties, new RocketMqMessageParser(mapper), state, health, factory,
                mock(TaskScheduler.class), journal).run(null);
        var capture = ArgumentCaptor.forClass(MessageListenerConcurrently.class);
        verify(client).registerMessageListener(capture.capture());
        listener = capture.getValue();
    }

    @AfterEach
    void close() {
        journal.close();
    }

    private MessageExt raw(String payload) {
        var message = new MessageExt();
        message.setBody(payload.getBytes(StandardCharsets.UTF_8));
        return message;
    }

    private MessageExt report(String id, String resource, String value, int time) {
        return raw("""
                {"msgType":"resource_report","msgId":"%s","data":[
                  {"statusCode":0,"subjectId":"test","resourceId":"%s","value":"%s","time":%d}]}
                """.formatted(id, resource, value, time));
    }

    @Test
    void allOccurrencesSurviveConsolidationAndWholeBatchRetry() {
        var batch = List.of(report("a","3.1.85","1",100), report("b","3.1.85","0",200),
                report("c","3.1.85","1",50), report("d","13.17.85","3",99),
                report("e","13.17.85","3",99), report("f","14.3.111","1",300),
                report("g","14.3.111","0",301));
        assertThat(listener.consumeMessage(batch, null)).isEqualTo(CONSUME_SUCCESS);
        assertThat(listener.consumeMessage(batch, null)).isEqualTo(CONSUME_SUCCESS);
        assertThat(state.snapshot().events()).hasSize(3);
        assertThat(journal.stats().duplicateOccurrences()).isEqualTo(7);
        assertThat(health.getPublishedEventCount()).isEqualTo(7);
        var page = journal.read(journal.read(null, null).resumeFrom(), 7L);
        assertThat(page.events()).extracting(e -> e.event().msgId()).containsExactly("a","b","c","d","e","f","g");
    }

    @Test
    void failedSecondTransactionDoesNotAcknowledgeAndRetryDoesNotRepublishThePrefix() throws Exception {
        var batch = List.of(report("a", "r", "1", 1), report("b", "r", "0", 2));
        try (var db = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("events.db"));
             var sql = db.createStatement()) {
            sql.execute("CREATE TRIGGER fault BEFORE UPDATE OF latest ON meta WHEN NEW.latest=2 "
                    + "BEGIN SELECT RAISE(ABORT,'failed'); END");
            assertThat(listener.consumeMessage(batch, null)).isEqualTo(RECONSUME_LATER);
            assertThat(journal.stats().latest()).isOne();
            assertThat(state.snapshot().cursor()).isOne();
            sql.execute("DROP TRIGGER fault");
            assertThat(listener.consumeMessage(batch, null)).isEqualTo(CONSUME_SUCCESS);
            assertThat(sql.executeQuery("SELECT count(*) FROM events").getInt(1)).isEqualTo(2);
            assertThat(state.snapshot().cursor()).isEqualTo(2);
            assertThat(journal.stats().duplicateOccurrences()).isOne();
        }
    }

    @Test
    void badPayloadsDoNotPoisonTheQueueAndPartialSuccessKeepsOriginalIndices(CapturedOutput output) {
        String before = journal.read(null, null).resumeFrom();
        var partial = raw("""
                {"msgType":"resource_report","msgId":"opaque","data":[
                  {"statusCode":0,"subjectId":"s","resourceId":"r","value":1},
                  {"statusCode":1,"subjectId":"s","resourceId":"r","value":0},
                  {"statusCode":0,"subjectId":"s","resourceId":"r","value":1}]}
                """);
        var unsupported = raw("{\"msgType\":\"something-unknown\"}");
        assertThat(listener.consumeMessage(List.of(raw("{private-credential"), unsupported, partial), null))
                .isEqualTo(CONSUME_SUCCESS);
        assertThat(health.parseFailures()).isEqualTo(2);
        assertThat(health.getIgnoredMessageCount()).isEqualTo(2);
        assertThat(journal.read(before, 0L).reason()).isEqualTo("partial_message");
        assertThat(journal.read(journal.read(null, null).resumeFrom(), 2L).events())
                .extracting(EventJournal.Occurrence::item).containsExactly(0, 2);
        assertThat(output).doesNotContain("private-credential", "something-unknown");
    }

    @Test
    void brokerOriginIdSurvivesRetryQueueOffsetChangeWhenProducerOmitsAqaraId() {
        var message = raw("""
                {"msgType":"spec_report","data":[{"statusCode":0,"deviceId":"s","endpointId":"2",
                  "functionCode":"DoorLock","traitCode":"LockState","value":true}]}
                """);
        message.setMsgId("original");
        assertThat(listener.consumeMessage(List.of(message), null)).isEqualTo(CONSUME_SUCCESS);
        MessageAccessor.setOriginMessageId(message, "original");
        message.setMsgId("changed");
        message.setQueueOffset(88);
        message.setReconsumeTimes(1);
        assertThat(listener.consumeMessage(List.of(message), null)).isEqualTo(CONSUME_SUCCESS);
        assertThat(journal.stats().duplicateOccurrences()).isOne();
    }

    @Test
    void blankOnlyInterruptsDeliveryWithoutPoisoningAnyProjection() {
        String before = journal.read(null, null).resumeFrom();
        var blank = report("blank", "3.1.85", "  ", 1);
        assertThat(listener.consumeMessage(List.of(blank), null)).isEqualTo(CONSUME_SUCCESS);
        assertThat(health.parseFailures()).isOne();
        assertThat(health.rejectedItems()).isOne();
        assertThat(journal.stats().latest()).isZero();
        assertThat(state.snapshot().events()).isEmpty();
        var gap = journal.read(before, null);
        assertThat(gap.reason()).isEqualTo("invalid_payload");
        assertThat(gap.resumeFrom()).isNotEqualTo(before);
        assertThat(gap.resumeFrom().split(":")[3]).isEqualTo(before.split(":")[3]);
    }

    @Test
    void partialRedeliveryKeepsEachAcceptedIndexOnceAfterSqlRollback() throws Exception {
        String before = journal.read(null, null).resumeFrom();
        var mixed = raw("""
                {"msgType":"resource_report","msgId":"mixed","data":[
                  {"statusCode":0,"subjectId":"s","resourceId":"3.1.85","value":"1","time":100},
                  {"statusCode":0,"subjectId":"s","resourceId":"3.1.85","value":"\u00a0"},
                  {"statusCode":0,"subjectId":"s","resourceId":"3.1.85","value":"0","time":200},
                  {"statusCode":0,"subjectId":"l","resourceId":"13.42.85","value":"redact-me"}]}
                """);
        try (var db = DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("events.db"));
             var sql = db.createStatement()) {
            sql.execute("CREATE TRIGGER fault BEFORE INSERT ON events WHEN NEW.item=2 "
                    + "BEGIN SELECT RAISE(ABORT,'fault'); END");
            assertThat(listener.consumeMessage(List.of(mixed), null)).isEqualTo(RECONSUME_LATER);
            assertThat(journal.stats().latest()).isZero();
            assertThat(state.snapshot().events()).isEmpty();
            assertThat(journal.read(before, null).reason()).isEqualTo("journal_failure");
            sql.execute("DROP TRIGGER fault");
        }
        mixed.setReconsumeTimes(1);
        assertThat(listener.consumeMessage(List.of(mixed), null)).isEqualTo(CONSUME_SUCCESS);
        var gap = journal.read(before, null);
        assertThat(gap.reason()).isEqualTo("partial_message");
        assertThat(listener.consumeMessage(List.of(mixed), null)).isEqualTo(CONSUME_SUCCESS);
        assertThat(journal.stats().duplicateOccurrences()).isEqualTo(3);
        assertThat(health.getPublishedEventCount()).isEqualTo(3);
        assertThat(health.rejectedItems()).isEqualTo(3);
        var page = journal.read(gap.resumeFrom(), 3L);
        assertThat(page.events()).extracting(EventJournal.Occurrence::item).containsExactly(0, 2, 3);
        assertThat(page.events()).extracting(e -> e.event().value()).containsExactly("1", "0", null);
        assertThat(page.events()).allMatch(e -> e.retries() == 1);
        assertThat(page.events().get(2).event().redacted()).isTrue();
        assertThat(state.snapshot().cursor()).isEqualTo(3);
    }
}
