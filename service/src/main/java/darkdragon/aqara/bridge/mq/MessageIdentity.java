package darkdragon.aqara.bridge.mq;

import org.apache.rocketmq.common.message.MessageAccessor;
import org.apache.rocketmq.common.message.MessageExt;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

final class MessageIdentity {
    private MessageIdentity() {}

    static byte[] digest(MessageExt message, String aqaraId) {
        // Include the original bytes so reuse of a producer ID with different reports cannot hide a wet event.
        String identity = aqaraId;
        if (identity == null) {
            identity = MessageAccessor.getOriginMessageId(message);
            if (identity == null || identity.isBlank()) {
                identity = message.getMsgId();
            }
            if (identity == null || identity.isBlank()) {
                identity = message.getBrokerName() + "/" + message.getQueueId() + "/" + message.getQueueOffset();
            }
        }
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(identity.getBytes(StandardCharsets.UTF_8));
            sha.update((byte) 0);
            return sha.digest(message.getBody());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
