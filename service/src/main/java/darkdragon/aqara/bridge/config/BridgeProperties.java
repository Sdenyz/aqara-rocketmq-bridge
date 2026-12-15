package darkdragon.aqara.bridge.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "bridge")
public class BridgeProperties {

    @NotBlank
    private String journalDirectory = "bridge-data";

    @Positive
    @jakarta.validation.constraints.Min(256)
    @jakarta.validation.constraints.Max(50000)
    private int journalMaxEvents = 50_000;

    @Positive
    @jakarta.validation.constraints.Max(7)
    private int journalDays = 7;

    public String getJournalDirectory() { return journalDirectory; }
    public void setJournalDirectory(String directory) { journalDirectory = directory; }
    public int getJournalMaxEvents() { return journalMaxEvents; }
    public void setJournalMaxEvents(int count) { journalMaxEvents = count; }
    public int getJournalDays() { return journalDays; }
    public void setJournalDays(int days) { journalDays = days; }

    @NotBlank
    private String appId;

    @NotBlank
    private String keyId;

    @NotBlank
    private String appKey;

    @NotBlank
    private String bridgeToken;

    @NotBlank
    private String mqNamesrvAddr;

    @NotBlank
    private String bridgePublicUrl;

    private boolean rocketmqEnabled = true;

    @Positive
    private long batchIntervalMs = 100;

    @Positive
    private long heartbeatIntervalSeconds = 15;

    public String getAppId() {
        return appId;
    }

    public void setAppId(String appId) {
        this.appId = appId;
    }

    public String getKeyId() {
        return keyId;
    }

    public void setKeyId(String keyId) {
        this.keyId = keyId;
    }

    public String getAppKey() {
        return appKey;
    }

    public void setAppKey(String appKey) {
        this.appKey = appKey;
    }

    public String getBridgeToken() {
        return bridgeToken;
    }

    public void setBridgeToken(String bridgeToken) {
        this.bridgeToken = bridgeToken;
    }

    public String getMqNamesrvAddr() {
        return mqNamesrvAddr;
    }

    public void setMqNamesrvAddr(String mqNamesrvAddr) {
        this.mqNamesrvAddr = mqNamesrvAddr;
    }

    public String getBridgePublicUrl() {
        return bridgePublicUrl;
    }

    public void setBridgePublicUrl(String bridgePublicUrl) {
        this.bridgePublicUrl = bridgePublicUrl;
    }

    public boolean isRocketmqEnabled() {
        return rocketmqEnabled;
    }

    public void setRocketmqEnabled(boolean rocketmqEnabled) {
        this.rocketmqEnabled = rocketmqEnabled;
    }

    public long getHeartbeatIntervalSeconds() {
        return heartbeatIntervalSeconds;
    }

    public long getBatchIntervalMs() {
        return batchIntervalMs;
    }

    public void setBatchIntervalMs(long batchIntervalMs) {
        this.batchIntervalMs = batchIntervalMs;
    }

    public void setHeartbeatIntervalSeconds(long heartbeatIntervalSeconds) {
        this.heartbeatIntervalSeconds = heartbeatIntervalSeconds;
    }
}
