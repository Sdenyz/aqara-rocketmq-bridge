package darkdragon.aqara.bridge.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import darkdragon.aqara.bridge.model.AqaraEvent;
import darkdragon.aqara.bridge.mq.RocketMqMessageParser;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RocketMqMessageParserTest {

    private final RocketMqMessageParser parser = new RocketMqMessageParser(new ObjectMapper());

    @Test
    void parsesResourceReportPayload() throws Exception {
        String payload = """
                {
                  \"msgId\": \"abc\",
                  \"openId\": \"open\",
                  \"msgType\": \"resource_report\",
                  \"data\": [
                    {
                      \"subjectId\": \"lumi.xxx\",
                      \"resourceId\": \"3.51.85\",
                      \"value\": \"1\",
                      \"time\": \"1710000000000\",
                      \"statusCode\": 0,
                      \"triggerSource\": {
                        \"type\": 21,
                        \"time\": \"1710000000\",
                        \"id\": \"AL.xxx\"
                      }
                    }
                  ]
                }
                """;

        List<AqaraEvent> events = parser.parse(payload);

        assertThat(events).hasSize(1);
        AqaraEvent event = events.get(0);
        assertThat(event.type()).isEqualTo("resource_report");
        assertThat(event.subjectId()).isEqualTo("lumi.xxx");
        assertThat(event.resourceId()).isEqualTo("3.51.85");
        assertThat(event.value()).isEqualTo("1");
        assertThat(event.time()).isEqualTo(1710000000000L);
        assertThat(event.statusCode()).isZero();
        assertThat(event.msgId()).isEqualTo("abc");
        assertThat(event.openId()).isEqualTo("open");
        assertThat(event.triggerSource()).isNotNull();
        assertThat(event.triggerSource().type()).isEqualTo(21);
    }

    @Test
    void parsesTraitReportPayloadWithTypedValue() throws Exception {
        String payload = """
                {
                  "msgId": "trait-abc",
                  "openId": "open",
                  "msgType": "spec_report",
                  "data": [
                    {
                      "deviceId": "matt.u200",
                      "endpointId": "2",
                      "functionCode": "DoorLock",
                      "traitCode": "DoorState",
                      "value": true,
                      "time": "1762430871166",
                      "statusCode": 0,
                      "attach": "ha_aqara_devices"
                    }
                  ]
                }
                """;

        List<AqaraEvent> events = parser.parse(payload);

        assertThat(events).hasSize(1);
        AqaraEvent event = events.get(0);
        assertThat(event.type()).isEqualTo("spec_report");
        assertThat(event.subjectId()).isEqualTo("matt.u200");
        assertThat(event.resourceId()).isEqualTo("2.DoorLock.DoorState");
        assertThat(event.value()).isEqualTo(true);
        assertThat(event.time()).isEqualTo(1762430871166L);
        assertThat(event.attach()).isEqualTo("ha_aqara_devices");
    }

    @Test
    void reportsWhyUnsupportedMessagesAreIgnored() throws Exception {
        RocketMqMessageParser.ParseResult result = parser.parseDetailed("""
                {"msgType":"device_online","data":[]}
                """);

        assertThat(result.messageType()).isEqualTo("device_online");
        assertThat(result.events()).isEmpty();
        assertThat(result.ignoredReason()).isEqualTo("unsupported_msg_type");
        assertThat(result.ignored()).isTrue();
    }

    @Test
    void reportsWhenSupportedMessagesContainNoValidEvents() throws Exception {
        RocketMqMessageParser.ParseResult result = parser.parseDetailed("""
                {"msgType":"spec_report","data":[{"statusCode":"0"}]}
                """);

        assertThat(result.messageType()).isEqualTo("spec_report");
        assertThat(result.events()).isEmpty();
        assertThat(result.ignoredReason()).isEqualTo("no_valid_events");
    }

    @Test
    void rejectsItemsWithoutAnIntegerStatusCode() throws Exception {
        String payload = """
                {
                  "msgType": "spec_report",
                  "data": [
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":1,"time":100},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":2,"time":101,"statusCode":null},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":3,"time":102,"statusCode":"0"},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":4,"time":103,"statusCode":{}},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":5,"time":104,"statusCode":0.5},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":6,"time":105,"statusCode":0}
                  ]
                }
                """;

        List<AqaraEvent> events = parser.parse(payload);

        assertThat(events).singleElement().satisfies(event -> {
            assertThat(event.value()).isEqualTo(6);
            assertThat(event.time()).isEqualTo(105L);
        });
    }

    @Test
    void skipsMalformedTimestampWithoutDroppingValidNeighbors() throws Exception {
        String payload = """
                {
                  "msgType": "spec_report",
                  "data": [
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":1,"time":"100","statusCode":0},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":2,"time":"not-a-time","statusCode":0},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":3,"time":"300","statusCode":0}
                  ]
                }
                """;

        List<AqaraEvent> events = parser.parse(payload);

        assertThat(events)
                .extracting(AqaraEvent::value, AqaraEvent::time)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(1, 100L),
                        org.assertj.core.groups.Tuple.tuple(3, 300L)
                );
    }

    @Test
    void rejectsNegativeNumericAndTextTimestamps() throws Exception {
        String payload = """
                {
                  "msgType": "spec_report",
                  "data": [
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":1,"time":-1,"statusCode":0},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":2,"time":"-2","statusCode":0},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":3,"time":0,"statusCode":0}
                  ]
                }
                """;

        List<AqaraEvent> events = parser.parse(payload);

        assertThat(events).singleElement().satisfies(event -> {
            assertThat(event.value()).isEqualTo(3);
            assertThat(event.time()).isZero();
        });
    }

    @Test
    void normalizesAbsentAndNullTimestampsWithoutDroppingValidNeighbors() throws Exception {
        String payload = """
                {
                  "msgType": "spec_report",
                  "data": [
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":1,"time":100,"statusCode":0},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":2,"statusCode":0},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":3,"time":null,"statusCode":0},
                    {"deviceId":"device","endpointId":2,"functionCode":"DoorLock","traitCode":"LockState","value":4,"time":400,"statusCode":0}
                  ]
                }
                """;

        List<AqaraEvent> events = parser.parse(payload);

        assertThat(events)
                .extracting(AqaraEvent::value, AqaraEvent::time)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(1, 100L),
                        org.assertj.core.groups.Tuple.tuple(2, 0L),
                        org.assertj.core.groups.Tuple.tuple(3, 0L),
                        org.assertj.core.groups.Tuple.tuple(4, 400L)
                );
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "", " ", "\t\r\n", "\u001c", "\u0085", "\u00a0", "\u1680", "\u2007", "\u2028",
            "\u2029", "\u202f", "\u205f", "\u3000", "\t\u00a0 \u2007\u0085\n"
    })
    void rejectsBlankNormalizedResource(String value) throws Exception {
        var payload = """
                {"msgType":"resource_report","data":[
                 {"subjectId":"s","resourceId":"r","statusCode":0,"value":%s}]}
                """.formatted(new ObjectMapper().writeValueAsString(value));
        var result = parser.parseDetailed(payload);
        assertThat(result.events()).isEmpty();
        assertThat(result.ignoredReason()).isEqualTo("no_valid_events");
        assertThat(result.rejected()).isOne();
    }

    @Test
    void preservesNonblankTextAndScalarConversionsWithoutTrimming() throws Exception {
        var result = parser.parseDetailed("""
                {"msgType":"resource_report","data":[
                 {"subjectId":"s","resourceId":"r","statusCode":0,"value":"  \\t0\\n "},
                 {"subjectId":"s","resourceId":"r","statusCode":0,"value":false},
                 {"subjectId":"s","resourceId":"r","statusCode":0,"value":0},
                 {"subjectId":"s","resourceId":"r","statusCode":0,"value":"\u200b"},
                 {"subjectId":"s","resourceId":"r","statusCode":0,"value":"\u00a0on\u00a0"}]}
                """);
        assertThat(result.events()).extracting(AqaraEvent::value)
                .containsExactly("  \t0\n ", "false", "0", "\u200b", "\u00a0on\u00a0");
        assertThat(result.rejected()).isZero();
    }

    @Test
    void typedTraitsKeepEmptyStringsWhitespaceAndStructures() throws Exception {
        var result = parser.parseDetailed("""
                {"msgType":"spec_report","data":[
                 {"deviceId":"s","endpointId":1,"functionCode":"a","traitCode":"b","statusCode":0,"value":""},
                 {"deviceId":"s","endpointId":1,"functionCode":"a","traitCode":"b","statusCode":0,"value":"  "},
                 {"deviceId":"s","endpointId":1,"functionCode":"a","traitCode":"b","statusCode":0,"value":{"a":[true,0]}},
                 {"deviceId":"s","endpointId":1,"functionCode":"a","traitCode":"b","statusCode":0,"value":null}]}
                """);
        assertThat(result.events()).extracting(AqaraEvent::value)
                .containsExactly("", "  ", java.util.Map.of("a", List.of(true, 0)));
        assertThat(result.rejected()).isOne();
    }
}
