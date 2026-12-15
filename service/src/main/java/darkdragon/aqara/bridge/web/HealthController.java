package darkdragon.aqara.bridge.web;

import darkdragon.aqara.bridge.config.BridgeProperties;
import darkdragon.aqara.bridge.model.HealthResponse;
import darkdragon.aqara.bridge.journal.EventJournal;
import java.net.URI;
import java.util.Set;
import darkdragon.aqara.bridge.mq.RocketMqHealth;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
public class HealthController {

    private final BridgeProperties bridgeProperties;
    private final RocketMqHealth rocketMqHealth;
    private final EventJournal journal;

    public HealthController(BridgeProperties bridgeProperties, RocketMqHealth rocketMqHealth, EventJournal journal) {
        this.journal = journal;
        this.bridgeProperties = bridgeProperties;
        this.rocketMqHealth = rocketMqHealth;
    }

    @GetMapping("/health")
    public HealthResponse health() {
        boolean started = bridgeProperties.isRocketmqEnabled() && rocketMqHealth.isStarted();
        String status = bridgeProperties.isRocketmqEnabled()
                ? (started ? "up" : rocketMqHealth.isFailed() ? "error" : "starting")
                : "degraded";

        if (!journal.healthy()) {
            status = "degraded";
        }
        return new HealthResponse(
                status,
                bridgeProperties.isRocketmqEnabled(),
                started,
                rocketMqHealth.isConsumerRegistered(),
                rocketMqHealth.getAssignedQueueCount(),
                rocketMqHealth.getLastMessageAt(),
                rocketMqHealth.getLastRawMessageAt(),
                rocketMqHealth.getLastParsedMessageAt(),
                rocketMqHealth.getLastPublishedEventAt(),
                rocketMqHealth.getRawMessageCount(),
                rocketMqHealth.getParsedMessageCount(),
                rocketMqHealth.getPublishedEventCount(),
                rocketMqHealth.getIgnoredMessageCount(),
                rocketMqHealth.getProcessingErrorCount(),
                safe(rocketMqHealth.getLastMessageType(), Set.of("resource_report", "spec_report", "device_online")),
                safe(rocketMqHealth.getLastIgnoredReason(), Set.of("unsupported_msg_type", "invalid_data",
                        "no_valid_events", "missing_msg_type", "message_limit", "invalid_payload")),
                publicOrigin(bridgeProperties.getBridgePublicUrl()),
                publicNameserver(bridgeProperties.getMqNamesrvAddr()),
                safe(rocketMqHealth.getLastError(), Set.of("invalid payload", "access denied", "Journal unavailable",
                        "RocketMQ consumer has no assigned queues", "RocketMQ heartbeat expired")),
                List.of("resource_report", "spec_report"),
                bridgeProperties.getHeartbeatIntervalSeconds()
        );
    }

    private static String safe(String value, Set<String> allowed) {
        return value == null || allowed.contains(value) ? value : "other";
    }

    private static String publicNameserver(String value) {
        return value != null && value.matches("[a-zA-Z0-9.-]+:[0-9]{1,5}") ? value : null;
    }

    private static String publicOrigin(String value) {
        try {
            URI uri = URI.create(value == null ? "" : value);
            if (uri.getHost() == null || !("https".equals(uri.getScheme()) || "http".equals(uri.getScheme()))) {
                return null;
            }
            return uri.getScheme() + "://" + uri.getHost() + (uri.getPort() < 0 ? "" : ":" + uri.getPort());
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }
}
