# Journal and operations

## Guarantees and failure boundaries

The broker callback is the earliest observable point. Valid items from one message commit together before success. A process death **before** commit needs broker redelivery. After commit the rows survive independently of legacy publication and acknowledgment. A redelivered retained message is idempotent. The reliable reader can reconnect and replay. An interrupted HA handler still needs durable idempotent processing. Nothing here guarantees that an Aqara device, account, cloud queue or HA action delivers exactly once.

EventBroadcaster remains a volatile last-arrival projection, with the upstream trait timestamp check and a 1,024-key cap. Oldest updated keys are evicted first. Its snapshot can be incomplete even after restart. It is never initialized from historical lock events. The local journal stores successful occurrences in commit order, including older timestamps and repeated values. Sibling order follows the array. Different callbacks may commit in a different order from arrival or source time.

| Input or fault | Behavior |
|---|---|
| Supported, valid resource or trait | Commit all accepted siblings, update legacy projection, then return success. A legacy publication failure requests redelivery. An already committed retry will not republish a legacy occurrence. |
| Duplicate | Match SHA-256 over the source ID, separator and original body bytes in this account-bound database. Prefer Aqara msgId, then broker origin ID, client ID and finally broker name, queue and offset. Retry count and offset changes do not change an available source ID. |
| No stable ID, rewritten payload, or expired rows | Identity is best effort. Distinct IDs survive even for identical values. Reuse of the same ID with byte-identical contents is indistinguishable from retry. Re-encoded or long-delayed redeliveries may reappear. Subject, resource, ordinal and source timestamp are retained for reconciliation. |
| Unsupported msgType | Count and ignore. No new subscription types. |
| Invalid JSON/UTF-8, missing type, bad envelope, oversized message or no valid items | Count, record a gap and finish the poison message without an endless retry. No raw quarantine. |
| Mixed message | Reject bad items, count them, commit valid neighbors with original indexes and change generation in the same serialized operation. HA must handle the interruption. |
| Failed commit, busy storage, full disk, unavailable journal or internal exception | No success for the callback batch. Request RECONSUME_LATER. Previously committed members deduplicate on retry. Ingestion failures rotate generation. A later new commit restores write health. If the file cannot be opened initially, keep HTTP degraded and do not start consumption. |
| Startup, observed loss of registration/assignment, expired broker response or parser loss | Change generation. Resume requires the explicit [v2 recovery handshake](protocol.md). Transient startup connection failures retain upstream exponential backoff, 5 s to 5 min. The running MQ client manages its own reconnect. Permanent initial broker validation failures retain the upstream startup failure behavior. |

Report limits are 256 KiB per callback message, 256 array items, 4,096 bytes of serialized JSON per item, 256 characters per subject, resource, message or account ID, and nesting depth 32. Status must be integer zero. Bad or negative source times are rejected. Zero or absent time means unknown. Routing and non-null values are required. RocketMQ soft pull thresholds are 128 messages or 8 MiB per queue. In-flight pulls, broker buffers and the client library can exceed those thresholds. HTTP sessions are separately bounded.

## Schema and settings

| Setting | Default | Meaning |
|---|---|---|
| JOURNAL_DIRECTORY | `bridge-data` | Dedicated local POSIX directory. The add-on and container set `/data/ha08-journal`. Standalone operators must persist it. Require mode 0700 and ownership by the Java user. |
| JOURNAL_DAYS | 7 | Valid 1–7. Age uses bridge storage time, never the source clock. |
| JOURNAL_MAX_EVENTS | 50000 | Valid 256–50000. Count or age can expire first. |
| BATCH_INTERVAL_MS | 100 | Tail polling and legacy batch period. Replay has no artificial interval. |
| HEARTBEAT_INTERVAL_SECONDS | 15 | Keep below the configured read timeout. Defaults match dev.7. |

The add-on exposes only its original six credentials and routing options. Tuning is via the service environment. The data directory contains `events.db`, SQLite sidecars and a persistent `journal.lock` marker. The file lock prevents concurrent bridge writers. A missing database with an existing marker, zero-length file, schema mismatch, integrity failure or changed account stops opening. A completely new directory creates a new random stream. An open file that disappears or changes inode fails identity checks. Never replace live data files.

* SQLite `user_version=2`. A fresh transaction creates v1 and applies v2. V1 contains one `meta(id=1, owner, stream, latest, floor, floor_token)` and `events(cursor INTEGER PRIMARY KEY, token, message BLOB, item, received, stored, report TEXT, UNIQUE(message,item))`. V2 adds non-null `retries` default zero and an expiry index on stored. Migration and version updates roll back together. Unknown future versions are refused. There is no downgrade DDL.
* The owner is a SHA-256 binding of app ID, key ID and nameserver separated by NUL. The app secret and bearer token are excluded. A changed key ID or endpoint requires deliberate migration. A project is one trust domain. The bridge has no per-person authorization inside a shared Aqara project. Never share a data volume, project or bearer across tenants.
* A serialized connection runs `BEGIN IMMEDIATE`, deduplication, inserts, high-water update, whole-message prefix eviction and COMMIT. No AUTOINCREMENT reuse after pruning because `latest` survives even an empty journal. The floor counter is also lifetime evicted rows. Store time is clamped to the retained tail. Time jumps can cause early or late expiry. Monitor host time. Expiry runs on inserts, opening a reader, initialization and every minute. Batches and slow readers do not pin read transactions.
* Use [WAL](https://www.sqlite.org/wal.html) and [synchronous FULL](https://www.sqlite.org/pragma.html#pragma_synchronous) for a sync at each commit. Trust still depends on filesystem, NVMe, hypervisor and power-loss behavior. Use local storage with functional locking, never a shared network filesystem. Startup runs quick_check and verifies a contiguous range. Numeric cursor validation and witnesses detect divergent branches, without promising detection of every bit flip.
* A 4,096-byte page size and `max_page_count=16384` cap the database at 64 MiB. At 56 MiB of occupied pages, reclaim approximately the oldest tenth, rounded through a complete message. Deleted pages are reusable, so file size need not shrink. WAL auto-checkpoint starts at 256 pages. `journal_size_limit=1048576` bounds reuse after reset only. Above 2 MiB require a successful truncate checkpoint before another write transaction. Cache spill is disabled to limit pages emitted per transaction. Allow room for a whole database-sized WAL transaction, shared memory and filesystem overhead. Budget at least 160 MiB free for the journal, excluding images and backups. A hard **volume** quota, when needed, belongs to the host. ENOSPC fails consumption.
* At 50,000 events the steady budget for seven days is approximately 7,143 occurrences/day or 5/minute. The synthetic mixed case used about 16.3 MiB including sidecars. A busy project, large payloads or device report storms shorten coverage. Compare retention against observed HA outage length and alert on dwindling headroom. The count is a ceiling, never a guaranteed week.

## Diagnose by stage

Public `GET /health` keeps beta fields and legacy status. Up requires an enabled ready consumer and healthy journal. Errors from free-form text are replaced with safe categories. HTTP reachability and `/actuator/health` describe process availability. For operational details send the configured Bearer header to `GET /v2/health`. It returns version 2, a nested `bridge` legacy response and separate fields.

| Signal | Interpretation and response |
|---|---|
| connected, lastBrokerResponse, bridge.consumerRegistered, bridge.assignedQueueCount, bridge.rocketmqStarted, reconnects | Successful startup probe, passive heartbeat replies or messages in a 90 s window, registration and assignment checked every 15 s. Reconnects counts readiness regained after loss. Check configuration and competing group members. Registration alone cannot detect every broken path. |
| bridge.rawMessageCount, bridge.lastRawMessageAt, bridge.parsedMessageCount, bridge.lastParsedMessageAt, bridge.ignoredMessageCount, parseFailures, lastParseFailure, rejectedItems | Separate reception, successful or partial parse, unsupported messages and invalid reports. Idle battery sensors provide no periodic proof. Investigate changes in parse failures without recording raw bodies. |
| journal.available, writable, persistenceFailures, lastFailureAt, committedMessages, acceptedOccurrences, duplicateOccurrences, lastCommitAt | Storage health and new local transactions. Compare with broker reception. Check permissions, free space, file identity and version on failure. Keep independent alarms active. |
| bridge.publishedEventCount, bridge.lastPublishedEventAt, bridge.lastMessageAt, legacyEvictions | Successful new occurrences offered to the legacy projection, which may consolidate or filter. lastMessageAt remains the compatibility alias. |
| journal.oldest, latest, retainedEvents, journalBytes, evictedOccurrences | Durable range, main file plus WAL and shared memory. `oldest=latest+1` means empty. Compare consumer checkpoints with oldest. |
| journal.gapDetections, lastGap, lastGapAt, resumeFailures, degraded, recoveryInProgress | Observed interruptions and rejected resumes are separate. Recovery reports local replay or nonpermanent degraded state. It says nothing about HA incident resolution. |
| subscribers, refused, maxSubscriberLag, sentOccurrences, lastSentAt | Eight shared HTTP slots. Lag measures latest minus last page emitted per active v2 reader, maximum across readers. Emissions count repeated deliveries across clients. Kernel buffers and HA application lag are invisible. |

Counts are per process except durable positions, retained count and eviction total. Check timestamps independently. Neither a quiet sensor nor an SSE heartbeat answers whether a new leak report would reach HA.

## Security and incident response

The default-deny filter allows only the exact public health and actuator health/info paths anonymously. Other paths require a single bearer header compared with MessageDigest.isEqual. Public URL output is limited to origin, nameservers to a simple host and port, and message types, reasons and errors to allowlists. Do not put secrets in either host name. HTTP is cleartext inside the network. Restrict access to the trusted HA segment, use TLS across trust boundaries and avoid public tunnels. Protect the bearer as access to the complete retained project history. Avoid request header logging, heap dumps, verbose client tracing or sharing backups.

The database is plaintext, mode 0600. The report projection omits openId, attach and triggerSource. Known A100 user resources 13.42.85 through 13.46.85 and common credential trait names retain metadata with redacted values. Arbitrary new traits may contain private information. The authenticated legacy endpoint still carries original fields for compatibility. Event times, subject IDs and access patterns remain sensitive. No raw payloads, ACL keys or bearer are stored as journal fields. Broker log arguments and stack traces are suppressed by the packaged logging configuration. Protect system logs, environment and configuration independently.

On suspected corruption, stop the sole consumer, preserve the whole directory and backups, investigate a copy offline, and check available space and account scope. Never delete WAL or the marker to force startup. Repair or restore a consistent cold backup, compare stream, witness and cursor with HA and raise a persistent gap. If no valid copy exists, retain the old directory separately and explicitly provision a new private directory and stream. Reconcile before allowing live effects. No automatic reset or alarm clearing.
