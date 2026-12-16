package darkdragon.aqara.bridge.mq;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import darkdragon.aqara.bridge.journal.EventJournal;
import darkdragon.aqara.bridge.journal.Report;
import com.fasterxml.jackson.databind.ObjectMapper;
import darkdragon.aqara.bridge.model.AqaraEvent;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

@Component
public class RocketMqMessageParser {

    private final ObjectMapper objectMapper;

    public RocketMqMessageParser(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper.copy()
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
        this.objectMapper.getFactory().setStreamReadConstraints(StreamReadConstraints.builder()
                .maxNestingDepth(32).build());
    }

    public List<AqaraEvent> parse(String payload) throws IOException {
        return parseDetailed(payload).events();
    }

    public ParseResult parseDetailed(String payload) throws IOException {
        JsonNode root = objectMapper.readTree(payload);
        String msgType = text(root, "msgType");
        if (msgType == null) {
            return new ParseResult(null, List.of(), "missing_msg_type");
        }
        if (!"resource_report".equals(msgType) && !"spec_report".equals(msgType)) {
            return new ParseResult(msgType, List.of(), "unsupported_msg_type");
        }

        String msgId = text(root, "msgId");
        String openId = text(root, "openId");
        List<AqaraEvent> events = new ArrayList<>();

        JsonNode data = root.path("data");
        if (!data.isArray()) {
            return new ParseResult(msgType, List.of(), "invalid_data");
        }

        if (data.size() > 256 || tooLong(msgId) || tooLong(openId)) {
            return new ParseResult(msgType, List.of(), "message_limit");
        }
        List<Integer> indices = new ArrayList<>();
        for (int i = 0; i < data.size(); i++) {
            JsonNode item = data.get(i);
            Integer statusCode = parseStatusCode(item.path("statusCode"));
            Long eventTime = parseLong(item.path("time"));
            if (statusCode == null || statusCode != 0 || eventTime == null || !item.hasNonNull("value")
                    || ("resource_report".equals(msgType) && item.path("value").isContainerNode())) {
                continue;
            }
            String subjectId;
            String resourceId;
            if ("spec_report".equals(msgType)) {
                subjectId = text(item, "deviceId");
                resourceId = traitCodePath(item);
            } else {
                subjectId = text(item, "subjectId");
                resourceId = text(item, "resourceId");
            }
            if (subjectId == null || resourceId == null || tooLong(subjectId) || tooLong(resourceId)
                    || objectMapper.writeValueAsBytes(item).length > 4096) {
                continue;
            }
            // Validate the normalized scalar before allocating an occurrence. A typed
            // spec value, including an empty string, retains its original JSON type.
            Object normalized = "spec_report".equals(msgType) ? value(item.path("value")) : text(item, "value");
            if (normalized == null) {
                continue;
            }
            indices.add(i);
            events.add(new AqaraEvent(
                    msgType,
                    subjectId,
                    resourceId,
                    normalized,
                    eventTime,
                    statusCode,
                    parseTriggerSource(item.path("triggerSource")),
                    text(item, "attach"),
                    msgId,
                    openId
            ));
        }

        return new ParseResult(
                msgType,
                List.copyOf(events),
                events.isEmpty() ? "no_valid_events" : null,
                List.copyOf(indices), data.size() - events.size()
        );
    }

    private static boolean tooLong(String field) {
        return field != null && field.length() > 256;
    }

    public record ParseResult(String messageType, List<AqaraEvent> events, String ignoredReason,
                              List<Integer> indices, int rejected) {
        public ParseResult(String messageType, List<AqaraEvent> events, String ignoredReason) {
            this(messageType, events, ignoredReason,
                    java.util.stream.IntStream.range(0, events.size()).boxed().toList(), 0);
        }

        public List<EventJournal.Entry> entries() {
            List<EventJournal.Entry> entries = new ArrayList<>();
            for (int i = 0; i < events.size(); i++) {
                entries.add(new EventJournal.Entry(indices.get(i), events.get(i)));
            }
            return entries;
        }

        public boolean ignored() {
            return events.isEmpty();
        }
    }

    private String traitCodePath(JsonNode item) {
        String endpointId = text(item, "endpointId");
        String functionCode = text(item, "functionCode");
        String traitCode = text(item, "traitCode");
        if (endpointId == null || functionCode == null || traitCode == null) {
            return null;
        }
        return String.join(".", endpointId, functionCode, traitCode);
    }

    private Object value(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        return objectMapper.convertValue(node, Object.class);
    }

    private AqaraEvent.TriggerSource parseTriggerSource(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }

        Integer type = node.hasNonNull("type") ? node.path("type").asInt() : null;
        Long time = node.hasNonNull("time") ? parseLong(node.path("time")) : null;
        String id = text(node, "id");
        return new AqaraEvent.TriggerSource(type, time, id);
    }

    private Integer parseStatusCode(JsonNode node) {
        if (node == null || !node.isIntegralNumber() || !node.canConvertToInt()) {
            return null;
        }
        return node.intValue();
    }

    private Long parseLong(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return 0L;
        }
        if (node.isIntegralNumber()) {
            if (!node.canConvertToLong()) {
                return null;
            }
            long value = node.longValue();
            return value >= 0 ? value : null;
        }
        if (!node.isTextual()) {
            return null;
        }
        String value = node.asText();
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            long parsed = Long.parseLong(value);
            return parsed >= 0 ? parsed : null;
        } catch (NumberFormatException exception) {
            return null;
        }
    }

    private String text(JsonNode node, String fieldName) {
        JsonNode value = node.path(fieldName);
        if (value.isMissingNode() || value.isNull()) {
            return null;
        }
        String text = value.asText();
        return Report.blank(text) ? null : text;
    }
}
