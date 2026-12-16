# Reliable SSE v2 and the Home Assistant contract

## Negotiation

Use the internal bridge URL. Authenticate both `GET /v2/health` and `GET /v2/events` with the same Bearer token as `/events`. Require HTTP 200 and integer `version: 2` on v2 health. Keep monitoring status while reading. To catch up, HA may read a functioning journal even while RocketMQ is disconnected. A missing v2 route on a **known legacy installation** allows explicit degraded fallback. Treat authentication failures, unknown versions, malformed frames, timeouts, a full server and unavailable storage as failures. Never downgrade automatically on these.

A reconnect after successfully processing cursor 1 could send

```http
GET /v2/events HTTP/1.1
Host: bridge.internal:8080
Accept: text/event-stream
Authorization: Bearer <configured-token>
Last-Event-ID: 11111111-1111-4111-8111-111111111111:22222222-2222-4222-8222-222222222222:1:44444444-aaaa-4000-8000-000000000001
```

Omit the last header only for initial enrollment. No query-string credentials. An unauthorized request returns 401, an exhausted shared limit returns 429. Retry connection failures with bounded exponential backoff and jitter. Use a streaming HTTP client with an explicit persisted header. A browser's [automatic last event ID](https://html.spec.whatwg.org/multipage/server-sent-events.html) reflects dispatch and can run ahead of application processing. Configure proxies for unbuffered streaming, no caching and timeouts longer than the heartbeat interval.

## Wire format

**BRIDGE-003 clarification.** Unredacted resource values must be nonblank strings after scalar conversion. Apply the same blank test as dev.8 (Python `str.strip()`), including NEL and nonbreaking spaces. Preserve nonblank values verbatim. Only intentional redaction permits null. Spec traits retain their non-null JSON values, including empty strings. An invalid resource causes `invalid_payload` or `partial_message`. It never receives a v2 cursor. Existing invalid rows block the journal before expiry and return `journal_unavailable` without a resume token. See the [offline procedure](bridge-003.md) for explicit recovery to a new stream. The existing wire version, checkpoint grammar and recovery reasons are unchanged.

UTF-8 SSE, JSON data, blank line between frames. The following full exchange starts **without** a checkpoint, with one retained dry report. A delayed wet arrives after the connection opens.

```text
event:hello
data:{"version":2,"journal":{"streamId":"11111111-1111-4111-8111-111111111111","generation":"22222222-2222-4222-8222-222222222222","oldest":1,"latest":1},"replayThrough":1,"brokerReady":true,"recoveryRequired":true,"reason":"bootstrap","resumeFrom":"11111111-1111-4111-8111-111111111111:22222222-2222-4222-8222-222222222222:0:33333333-aaaa-4000-8000-000000000000"}

event:replay
id:11111111-1111-4111-8111-111111111111:22222222-2222-4222-8222-222222222222:1:44444444-aaaa-4000-8000-000000000001
data:{"version":2,"journal":{"streamId":"11111111-1111-4111-8111-111111111111","generation":"22222222-2222-4222-8222-222222222222","oldest":1,"latest":1},"replayThrough":1,"brokerReady":true,"recoveryRequired":false,"events":[{"cursor":1,"checkpoint":"11111111-1111-4111-8111-111111111111:22222222-2222-4222-8222-222222222222:1:44444444-aaaa-4000-8000-000000000001","item":0,"receivedAt":1710000000600,"retries":0,"event":{"type":"resource_report","subjectId":"example-sensor","resourceId":"3.1.85","value":"0","time":1710000000100,"msgId":"source-1","redacted":false}}]}

event:live
id:11111111-1111-4111-8111-111111111111:22222222-2222-4222-8222-222222222222:2:55555555-aaaa-4000-8000-000000000002
data:{"version":2,"journal":{"streamId":"11111111-1111-4111-8111-111111111111","generation":"22222222-2222-4222-8222-222222222222","oldest":1,"latest":2},"replayThrough":1,"brokerReady":true,"recoveryRequired":false,"events":[{"cursor":2,"checkpoint":"11111111-1111-4111-8111-111111111111:22222222-2222-4222-8222-222222222222:2:55555555-aaaa-4000-8000-000000000002","item":0,"receivedAt":1710000000700,"retries":0,"event":{"type":"resource_report","subjectId":"example-sensor","resourceId":"3.1.85","value":"1","time":1710000000000,"msgId":"source-2","redacted":false}}]}

event:heartbeat
data:{"version":2,"journal":{"streamId":"11111111-1111-4111-8111-111111111111","generation":"22222222-2222-4222-8222-222222222222","oldest":1,"latest":2},"replayThrough":1,"brokerReady":true,"recoveryRequired":false}

```

* `journal.streamId` is a random UUID kept in the database. `generation` is a fresh UUID at every process open and after detected ingestion interruptions. Neither is a device identifier. `oldest` is the first available cursor, or `latest + 1` when empty. `latest` is the committed high water, including after complete eviction. Cursors are positive signed 64-bit integers, zero denotes the initial boundary.
* Each checkpoint is an opaque, case-sensitive string of canonical lowercase UUIDs and decimal cursor, `stream:generation:cursor:witness`. A random witness belongs to that particular committed occurrence. The retained floor has its own witness. This detects a restored branch that reuses a sequence number with a different row. Restoration of an identical prefix is indistinguishable from restart, so even a matching witness requires recovery across generations. The token provides continuity checking, never authorization.
* `hello` fixes the inclusive replay cut at open. `resumeFrom` names the input boundary and can be saved for a new empty enrollment after recording unknown prior coverage. No state snapshot is involved. `replay` contains cursors through that cut. `live` begins with the next cursor. Pages never straddle the cut. A single ordered SELECT loop follows both phases. Writes before or during the transition remain discoverable, subject to retention. A reconnect creates a new cut.
* Each nonempty data frame has up to 16 occurrences. The SSE ID equals the final item's checkpoint. Each item carries its own checkpoint, original zero-based array index, bridge callback reception time in epoch milliseconds, broker reconsume count, and the projected event. `event.time` is the unmodified source integer (0 for absent/null), potentially skewed. Resource values are strings and traits keep JSON types. Only successful reports are accepted. `redacted:true` means the value was deliberately omitted. A source message ID can be absent. Do not deduplicate by value, timestamp or source ID alone.
* Only `replay` and `live` have an SSE ID. `heartbeat` reports transport activity and current readiness, normally every 15 s during inactivity. It does not attest to vendor delivery. `recoveryRequired` is a warning on this frame. **HA must latch earlier uncertainty independently.** A later false value cannot clear it.
* Live means committed after this connection opened. The broker may be delivering an old queue entry or retry. There is no global source order or promise of freshness. Each reader has its own position. The application fetches at most one pending page ahead, with no per-subscriber event queue or long-lived SQL transaction. Its send counter precedes network receipt. Writers never wait for HTTP acknowledgments. Polling defaults to 100 ms at the tail and full replay pages stream immediately. A slow reader may encounter eviction or transport closure.

## Recovery

A terminal `gap` is an HTTP 200 SSE control frame, followed by EOF. For example, reconnecting with the request above after entries 1 and 2 were evicted gives

```text
event:gap
data:{"version":2,"journal":{"streamId":"11111111-1111-4111-8111-111111111111","generation":"22222222-2222-4222-8222-222222222222","oldest":3,"latest":7},"brokerReady":true,"recoveryRequired":true,"reason":"retention","resumeFrom":"11111111-1111-4111-8111-111111111111:22222222-2222-4222-8222-222222222222:2:55555555-aaaa-4000-8000-000000000002"}

```

| Reason | What HA must do |
|---|---|
| `invalid_cursor`, `wrong_stream`, `future_cursor`, `history_changed` | Preserve the old checkpoint for diagnosis. Check the endpoint, owner, backup lineage and schema. Require explicit re-enrollment before accepting the offered floor. |
| `retention` | History preceding `oldest` is incomplete for this reader. This includes first enrollment after eviction. Record an incident, reconcile, and explicitly adopt the offered floor to recover all remaining rows. A checkpoint exactly at `oldest - 1` with the matching witness is valid. |
| `bridge_start`, `readiness_lost`, `invalid_payload`, `partial_message`, `ingestion_failure`, `journal_failure` | A generation boundary with a valid checkpoint preserves its exact cursor and witness under the new generation. Persist the interruption first. Reconnect with that `resumeFrom` to read the backlog. The reason identifies the most recent interruption, multiple interruptions can coalesce. |
| `journal_unavailable` | No safe resume token is offered. Retain the previous checkpoint, alert, retry after repair. The journal window can be missing or stale. |
| EOF without gap, heartbeat timeout, broken JSON or unexpected cursor | Keep the last durably processed checkpoint. Mark coverage uncertain and reconnect. If an item fails processing, retry that item before advancing. |

A gap never has an ID. An offered recovery boundary is **not** an acknowledgment. For example, the retention response above records missing coverage and offers 2 so HA can request 3 onward. Do not automatically copy it into the normal checkpoint. Persist a separate gap record and operator decision when history was lost. Keep the notification safety gate closed pending reconciliation and incident resolution.

## Review of Aqara Devices Extended 1.5.3-dev.7

Inspected [the pinned source](https://github.com/Sdenyz/ha-aqara-devices/tree/1e9b002552fd990f7fe53cfff445821701a78678/custom_components/ha_aqara_devices). No integration edits were made.

* `push.py` checks unauthenticated `/health` for up and rocketmqStarted, subscribes resources and requests bearer-authenticated `/events`. It rechecks health on incoming lines every 60 s, uses a 90 s read timeout, rejects frames over 1 MiB and ignores IDs. It accepts snapshot and batch only, re-enables polling on disconnect and resubscribes on reconnect. Keep that flow for legacy users. It can lose intermediate reports.
* `_apply_events` coalesces pending coordinator state, flushing on recognized occurrences. The per-device/resource event cache retains 256 digests derived from message ID, timestamp and resource. A100 Pro door events (13.17.85) require batch, message ID, value 0–5, nondecreasing source time at or after connection start, and age between −5 and 60 seconds. Monitored child and independently polled lock paths skip snapshot state. `observations.py` normalizes positive millisecond times up to 5 s ahead.
* `monitored.py` uses a bounded identity cache and checks source watermarks before `LeakJournal.observe`. An older wet can therefore be discarded. Untimed wet has a special allowance. `leaks.py` can independently reject an old wet against a persisted watermark. Its private per-entry store in `__init__.py` uses delayed saving (one second) and flush on unload. Wet revisions are in memory. These are insufficient as a durable processing acknowledgment.
* `polling.py` groups per-device requests with request limits, cooldowns and bounded isolated fallback. `_merge_poll` uses push revisions, ordering and agreement checks. A dry poll cannot resolve an existing alarm. `scene_notifications.py` checks current wet, unresolved incidents, subscription, observation reliability since connection, recent alarm evidence and wet revisions before dispatch. `diagnostics.py` reports redacted transport, monitoring, usage and scene state. Preserve those checks, add explicit gap and replay gates.

## Next task for HA

1. Implement a v2 reader behind opt-in negotiation. Use one serialized processing loop per entry. Persist a private versioned record with stream, generation, cursor, witness, outstanding recovery, unresolved incidents, deduplication and pending effect disposition. Protect diagnostics from raw identities and tokens.
2. Validate contiguous cursors and frame identity. Use stream, cursor and witness to recognize retries across a restart. Keep source identity plus item index as additional evidence for repeats after eviction. Never merge equal values into one occurrence. Process **every wet** (3.1.85) in the incident path before timestamp-based state filtering. A delayed wet stays visible even if a newer dry is the displayed reading. Never resolve protection with a replayed dry, snapshot, poll, expired timestamp or unknown gap.
3. Apply an occurrence idempotently and await durable safety state before advancing. Prefer one atomic store update for incident and checkpoint. If separate, save the incident and deduplication first, await success, then save the checkpoint. Crash before either write causes replay. Crash between writes must be safe to repeat. Use a durable outbox or suppress uncertain non-idempotent effects. A received HTTP frame alone advances nothing.
4. Never emit household access, welcome or notification actions for replay, snapshots, retries, duplicate identities, delayed or untimed lock entries, or a recovering stream. Require an independently verified fresh live occurrence and the existing connection and safety predicates. A corrected dry observation may update state subject to ordering. It cannot automatically reopen a valve.
5. Use the existing grouped poller for current state after gaps, broker loss or restart. Respect API budgets, rate limiting, missing devices, push revisions and partial results. Do not turn current-state agreement into proof of complete history. Require an explicit safety resolution policy. Keep native protection independent. Test store failures, restart between writes, replayed knocks, equal timestamps, late wet, reconnect and every gap reason before enabling any dependent automation.
