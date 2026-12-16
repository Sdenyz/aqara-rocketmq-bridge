package darkdragon.aqara.bridge.journal;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import darkdragon.aqara.bridge.model.AqaraEvent;

import java.io.IOException;
import java.util.Locale;
import java.util.Set;

/** The deliberately smaller persisted and replayable subset of an Aqara event. */
public record Report(String type, String subjectId, String resourceId, Object value,
                     long time, String msgId, boolean redacted) {
    private static final Set<String> A100_USER_IDS = Set.of(
            "13.42.85", "13.43.85", "13.44.85", "13.45.85", "13.46.85");
    private static final Set<String> FIELDS = Set.of(
            "type", "subjectId", "resourceId", "value", "time", "msgId", "redacted");
    private static final ObjectMapper STORED = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    /** Match the dev.8 str.strip() boundary, including NBSP, narrow NBSP, figure space and NEL. */
    public static boolean blank(String text) {
        return text == null || text.codePoints().allMatch(c ->
                Character.isWhitespace(c) || Character.isSpaceChar(c) || c == 0x85);
    }

    private static boolean sensitive(String resourceId) {
        String resource = resourceId.toLowerCase(Locale.ROOT);
        return A100_USER_IDS.contains(resource) || resource.contains("credential")
                || resource.contains("password") || resource.contains("userid")
                || resource.contains("pincode") || resource.contains("fingerprint");
    }

    public Report {
        if (!("resource_report".equals(type) || "spec_report".equals(type))
                || !identifier(subjectId) || !identifier(resourceId) || (msgId != null && !identifier(msgId))
                || time < 0 || redacted != sensitive(resourceId)) {
            throw new IllegalArgumentException("Invalid report metadata");
        }
        if (!redacted && "resource_report".equals(type)) {
            if (value == null || (value instanceof String text && blank(text))) {
                throw new BlankResource();
            }
            if (!(value instanceof String)) {
                throw new IllegalArgumentException("Invalid resource type");
            }
        }
        if (redacted != (value == null)) {
            throw new IllegalArgumentException("Invalid report value");
        }
    }

    /** The only recoverable defect. Do not classify arbitrary malformed rows as blanks. */
    static final class BlankResource extends IllegalArgumentException {}

    private static boolean identifier(String value) {
        return !blank(value) && value.length() <= 256;
    }

    public static Report from(AqaraEvent event) {
        boolean redact = sensitive(event.resourceId());
        return new Report(event.type(), event.subjectId(), event.resourceId(), redact ? null : event.value(),
                event.time(), event.msgId(), redact);
    }

    /** Avoid default Jackson scalar coercion or implicit zero/false for a missing stored field. */
    static Report decode(String json) throws IOException {
        JsonNode node = STORED.readTree(json);
        if (node == null || !node.isObject() || !node.has("value")
                || !node.path("time").isIntegralNumber() || !node.path("time").canConvertToLong()
                || !node.path("redacted").isBoolean()
                || (node.hasNonNull("msgId") && !node.get("msgId").isTextual())) {
            throw new IOException("Invalid stored report");
        }
        var names = node.fieldNames();
        while (names.hasNext()) {
            if (!FIELDS.contains(names.next())) {
                throw new IOException("Unexpected stored field");
            }
        }
        return new Report(node.path("type").textValue(), node.path("subjectId").textValue(),
                node.path("resourceId").textValue(), STORED.treeToValue(node.get("value"), Object.class),
                node.get("time").longValue(), node.path("msgId").textValue(), node.get("redacted").booleanValue());
    }
}
