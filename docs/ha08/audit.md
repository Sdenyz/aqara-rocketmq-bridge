# BRIDGE-001 design review

## Revisions and evidence

The working base is Darkdragon14/aqara-rocketmq-bridge main and v1.2.0-beta.4, both `565413e4fdd425757f13ecbb68bb363eaab6fab0`. Sdenyz/main matched. Remote heads, tags, releases and issues including PRs showed no later main or release during review. [Stable v1.1.2](https://github.com/Darkdragon14/aqara-rocketmq-bridge/releases/tag/v1.1.2) peels to `382898d7dc570a403491ac2f0f399e9124051738`. [#15](https://github.com/Darkdragon14/aqara-rocketmq-bridge/pull/15) added connection fallback, retries and cleanup. [#16](https://github.com/Darkdragon14/aqara-rocketmq-bridge/pull/16) added typed traits. The betas then checked registration and assignment (beta.2 add-on superseded by .3) and added [pipeline diagnostics](https://github.com/Darkdragon14/aqara-rocketmq-bridge/releases/tag/v1.2.0-beta.4). [#2](https://github.com/Darkdragon14/aqara-rocketmq-bridge/issues/2) describes EU authentication trouble before delivery. None establishes vendor retry guarantees.

Both revisions key EventBroadcaster by subject and resource. Two publishes increment the local counter twice but overwrite the first entry. Both batchSince and snapshot iterate that map. LegacyConsolidationTest reproduces this deterministically for wet/dry, two knocks and M1S music status, including reconnect. Beta also rejects older trait timestamps. The counter resets on process restart. No household incident is inferred. The old listener returned success after in-memory publication, retried malformed JSON, and could count failed or filtered items as published.

## Choice

| Approach | Failure behavior and cost |
|---|---|
| In-memory FIFO beside latest state | Cheap, solves short bursts. An acknowledged occurrence disappears on eviction or process loss. A boot UUID only detects the loss. |
| SQLite beside latest state, versioned SSE | Selected. A single local commit covers siblings, deduplication and pruning. Seek by integer cursor for each reader. One embedded dependency, bounded files, independent of HA uptime. Full sync costs a storage flush per new message. |
| MQTT persistent session with stable client ID, non-retained QoS 1, bounded broker queues, explicit manual acknowledgments and durable subscriber state | Requires a broker and a policy for session expiry, fan-out, invalidation and replay. PUBACK can precede HA persistence. QoS 2 still cannot atomically apply HA state. Retained last values lose transitions. |
| Framed append log with checksums, fsync, index and segment rotation, or embedded key/value store | Viable, but rebuilding deduplication, crash truncation, compaction, consistent scans and schema upgrades adds work here. |

Keep upstream Java 17, WebFlux, SSE and the latest map for dev.7. A separate endpoint avoids upgrading a snapshot into evidence of delivery. Polling helps reconcile current state. It cannot reconstruct an intermediate wet report.

## Broker boundary

Reviewed the [4.x push contract](https://rocketmq.apache.org/docs/4.x/consumer/02push/), [consumer practices](https://rocketmq.apache.org/docs/best-practice-consumer/) and the Maven 4.9.8 client/common sources. In particular see [ConsumeMessageConcurrentlyService](https://github.com/apache/rocketmq/blob/rocketmq-all-4.9.8/client/src/main/java/org/apache/rocketmq/client/impl/consumer/ConsumeMessageConcurrentlyService.java), DefaultMQPushConsumerImpl, RebalancePushImpl and MessageClientExt.

* Same app ID group and topic, wildcard subscription, ACL signing, no VIP, clustering, concurrent callback (default one message, 20 threads). Saved queue offsets take precedence over the existing now minus ten minutes timestamp. With no stored offset, retries start at the retry topic maximum. Sharing a group can split queues.
* CONSUME_SUCCESS normally acknowledges through the last item. RECONSUME_LATER resets ackIndex to -1. Clustering attempts send-back for every member. Client fallback can publish to the retry topic. Failed send-back can be resubmitted locally after five seconds. Removal from the process queue updates the offset store separately. Default client max reconsumption resolves to 16. Crashes, rebalance, timeout, retention and broker policy all matter.
* A client message ID prefers the producer unique key and otherwise uses the physical offset ID. Retry topic, queue and offset may change. A queue offset is local to its broker/topic/queue. Gaps in sampled offsets across concurrent callbacks would give false positives. No global order, guaranteed retry path, DLQ access, offset history or producer uniqueness is assumed for Aqara. Signed heartbeat success and local assignment are only observations. No extra Aqara Open API call is needed.
* Code and local broker behavior cannot establish what a managed China mainland broker accepts. Preserve source time separately and checkpoint local commit order. Treat every known interruption conservatively. Silent loss before the callback can remain undetectable.

The [integration proposal](https://github.com/Sdenyz/ha-aqara-devices/blob/1e9b002552fd990f7fe53cfff445821701a78678/docs/ha08-bridge-event-proposal.md) motivates the split. The [client contract](protocol.md) records the audit of the actual pinned integration and required changes.
