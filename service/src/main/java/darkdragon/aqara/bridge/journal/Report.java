package darkdragon.aqara.bridge.journal;

import darkdragon.aqara.bridge.model.AqaraEvent;

import java.util.Locale;
import java.util.Set;

/** The deliberately smaller persisted and replayable subset of an Aqara event. */
public record Report(String type, String subjectId, String resourceId, Object value,
                     long time, String msgId, boolean redacted) {
    private static final Set<String> A100_USER_IDS = Set.of(
            "13.42.85", "13.43.85", "13.44.85", "13.45.85", "13.46.85");

    public static Report from(AqaraEvent event) {
        String resource = event.resourceId().toLowerCase(Locale.ROOT);
        boolean redact = A100_USER_IDS.contains(resource) || resource.contains("credential")
                || resource.contains("password") || resource.contains("userid")
                || resource.contains("pincode") || resource.contains("fingerprint");
        return new Report(event.type(), event.subjectId(), event.resourceId(), redact ? null : event.value(),
                event.time(), event.msgId(), redact);
    }
}
