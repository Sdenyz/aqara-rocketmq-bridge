# BRIDGE-001 validation report

## Evidence

The original 565413e baseline passed all 58 tests. The implementation passed `mvn -B clean verify` with **85 tests, no failures, errors or skips** on Temurin 17 Linux x86-64. A separate explicit benchmark test passed. Run from the repository root with a JDK and Maven.

```sh
mvn -B -f service/pom.xml clean verify
bash validation/broker/run.sh
mvn -B -f service/pom.xml -Dtest=JournalBenchmark \
  '-DargLine=-Xms64m -Xmx256m -XX:ActiveProcessorCount=2' test
```

The opt-in broker script needs JAVA_HOME pointing to a Linux amd64 JDK and a local Docker daemon. Its separate Maven project keeps the old server dependencies out of the application. A network-disabled container runs a stock Apache 4.9.8 nameserver, broker, producer and separate packaged Spring process on loopback. It creates a synthetic topic, accepts two siblings, suppresses a second send of the same producer body, forces an SQLite transaction failure with a temporary trigger, removes the trigger and verifies **both siblings of the retried message** have positive broker retry counts. The run passed. This broker did not enforce Aqara ACL policy. The inherited signed heartbeat, denial, cleanup and reconnect tests also ran against local remoting endpoints.

| Coverage | Evidence |
|---|---|
| 1–5 rapid wet/dry, identical knocks, duplicates, multiple items, source disorder | LegacyConsolidationTest, EventBroadcasterTest, JournalIngestionTest and EventJournalTest contrast the two readers and check distinct IDs, siblings, delayed wet, identical values and broker origin IDs across retry. |
| 6–9 transaction failure, crash boundaries and continuity | Actual SQLite trigger aborts on item two and on message two in a callback. CrashRecoveryTest halts a child JVM inside the SQLite update listener before COMMIT and after return from append before acknowledgment. Reopen and simulated redelivery yield the correct prefix once. |
| 10–14 disconnect, expiry, invalid/future/wrong stream, restore | ReliableStreamTest uses a real HTTP server. EventJournalTest checks an expired empty history, whole-message eviction, floor resume, old backup catching up with divergent rows, replacement and removal while open. |
| 15–17 pressure, concurrent reads, transitions | Semaphore exhaustion and release across eight mixed sessions, zero downstream demand, bounded 16-row pages, concurrent readers and a writer crossing the cut, legacy snapshot followed by a new batch, readiness loss and recovery. |
| 18–21 malformed, authentication, dev.7 SSE and health | Mixed valid/invalid items, malformed JSON, unsupported types, tokenless encoded and matrix paths, sanitized errors and URLs, legacy fields, typed values, snapshot/batch/heartbeat. |
| 22–24 packaging, schema and exhaustion | Disposable two-container restart, v1→v2 migration and rollback on index conflict, unknown version, corrupt file, shared permissions, second owner, actual SQLITE_FULL via a lowered page limit, and 15,360 large synthetic reports forcing early physical eviction. |

An additional loopback probe ran the pinned dev.7 Python `_check_health`, `_stream_events` and `_dispatch_sse_event` method bodies with aiohttp against the Java server. It received snapshot then batch. Broker readiness was simulated after disabled startup and coordinator application was captured. This was a compatibility probe, not a running HA Core instance.

The local Docker VFS builder exhausted its 7.9 GiB workspace copying the Maven stage. A smaller build used the locally packaged JAR with the same HA Bookworm runtime, Temurin JRE and startup script. Two amd64 containers sharing a fresh private data volume passed `bash validation/addon-restart.sh ha08-validation:dev` with external networking and RocketMQ disabled. The test checks directory and database owners/modes, stable stream ID and a new generation. File tests independently prove nonempty cursor continuity. Full CI builds for linux/amd64 and linux/arm64 and all three manifest linters passed on the branch. The CI restart job runs on amd64. No native arm64 hardware, Supervisor upgrade or real HA backup restore was exercised.

## Synthetic performance

A cloud Linux x86-64 worker had a 2 CPU quota, 8 GiB cgroup memory limit and overlay filesystem. The benchmark JVM used Java 17, 64–256 MiB heap, two active processors, in-process loopback clients and real file-backed SQLite with WAL and FULL. The workload cycles twelve synthetic subjects, eight leak, two curtain-like, door and M1S status resources, one report per commit. IDs and source times vary. After 1,000 warmup commits it paced 100 reports, paused for eight seconds, filled to 50,000, repeated 10,000 retained keys and appended 5,000 more. The final two phases used one and four simultaneous HTTP readers. Figures are one run, without confidence intervals. These are **not production N150, Proxmox or physical NVMe measurements**.

| Phase | Samples | p50 / p95 / p99 ms | Occurrences/s | CPU % | End RSS MiB | DB + sidecars MiB |
|---|---:|---:|---:|---:|---:|---:|
| Paced append → live SSE | 100 | 74.299 / 102.573 / 104.214 | 5.0 | 4.88 | 242.9 | 1.37 |
| Idle, one subscriber | 8 s | — | 0 | 1.12 | 242.9 | 1.37 |
| Single report commit | 48,900 | 0.260 / 0.450 / 1.325 | 3,357 | 44.68 | 240.6 | 16.27 |
| Duplicate | 10,000 | 0.013 / 0.020 / 0.055 | 47,118 | 183.76 | 240.9 | 16.27 |
| Commit with eviction | 5,000 | 0.276 / 0.546 / 1.478 | 3,014 | 51.23 | 241.0 | 16.31 |
| Local 16-item page | 3,125 | 0.039 / 0.189 / 0.341 | 207,018 | 190.46 | 251.7 | 16.31 |
| HTTP replay, one reader | 3,125 frames | 0.036 / 0.743 / 2.842 | 59,558 | 200.11 | 262.4 | 16.31 |
| HTTP replay, four readers | 12,500 frames | 0.380 / 1.391 / 4.477 | 92,417 | 199.16 | 265.6 | 16.31 |

CPU is JVM process time divided by wall time, 100% represents one core. Timers and short windows introduce rounding. Peak process RSS was 271,984 KiB, including Spring, tests and clients. Replay throughput is aggregate, 200,000 deliveries to four readers. HTTP replay latency measures one buffered frame read after hello. It excludes HA processing and checkpoint writes. Saturating replay used both available CPUs. A subscriber cap bounds concurrency, without promising low CPU during catch-up.

Linux process write accounting increased by 1,369,735,168 bytes during fill and 233,357,312 during eviction, about 27.4 and 45.6 KiB per single-item transaction respectively. Duplicate, idle and replay phases recorded zero additional writes. These measurements include SQLite indexes, metadata and checkpoints. They do not measure physical flash wear. The limit of 50,000 keeps this workload well within 64 MiB. Seven days allows short outages at modest report rates. Full sync is an intentional write cost. Batch siblings share a flush, independent messages do not wait for another callback.

A separate comparison used an isolated build of 565413e and two runs of the same listener path on this branch, a disabled external consumer, a real HTTP reader and 100 sequential synthetic callback invocations after ten warmups. It slept `50 + floorMod(47*i,101)` milliseconds between completed reads and the next callback. It excluded heartbeat frames and measured from entry through receipt of the corresponding whole SSE frame. All used the default 100 ms interval.

| Route | p50 / p95 / p99 ms |
|---|---:|
| Upstream legacy | 50.17 / 95.10 / 100.12 |
| Fork v2 | 50.47 / 96.75 / 101.56 |
| Fork legacy | 49.43 / 99.86 / 102.58 |

Poll alignment explains why the different paced workload above produces different percentiles. The observed v2 p95 difference was 1.65 ms. These results cannot characterize tail behavior under concurrent household load or power loss.

## Dependency review and second pass

Reviewed runtime coordinates from Maven dependency trees against a downloaded snapshot of GitHub's reviewed advisory database, using a local version-range comparison including normalized version suffixes. This was a triage exercise, not a certified scanner or native image audit. The Spring Boot parent moved from 3.3.4 to 3.5.16 within Java 17. Explicit versions cover Netty, Jackson, Log4j API, Commons Lang, BeanUtils and Fastjson. Fastjson safe mode is set before consumer initialization. The maintained at.yawk LZ4 implementation replaces the old org.lz4 artifact. The real broker retry test was repeated with these dependencies.

Xerial SQLite JDBC 3.55.0.0 contributed 12,391,510 compressed bytes and included Linux x86_64 and aarch64 natives. It postdates the [older attacker-controlled JDBC URL issue](https://github.com/advisories/GHSA-6phf-6h5g-97j2). No match for this Xerial version was found in that comparison. Use a private writable tmp area allowing native library loading. Validate binaries on both architectures and scan the JRE, OS and SQLite native library before distribution. The resulting Boot JAR was 52,513,592 bytes, compared with roughly 37 MiB initially. The local amd64 runtime image was about 283 MiB uncompressed.

Residual matches on Spring Framework 6.2.19 include [EscapedErrors](https://github.com/advisories/GHSA-549f-4rpc-3rw9), [functional header predicates](https://github.com/advisories/GHSA-9qf2-26p9-2q2q) and [fragment SSE rendering](https://github.com/advisories/GHSA-j9f9-w8pj-32f8). The service has annotated controllers, explicit WebFilter authorization and JSON records in SSE. It uses no template error rendering, functional authorization predicates or HTML fragment rendering. No affected use was identified in this code review. Retain these findings for review and plan a supported framework upgrade before stable distribution. Treat the older broker client and all native dependencies as separate maintenance risks. The isolated test server is excluded from the product.

The second review traced failure paths from callback to checkpoint again. It found that a prefetched page was counted too early, an open handle could outlive its path and the DB could reach its hard cap before count eviction with large reports. Corrections move send accounting to emission, validate the file identity and trim early. Duplicate checks now run inside the transaction and an uncertain rollback blocks reuse. A shared directory is refused without chmod. Targeted tests were added and the complete suite rerun. No production account, home network, hardware, deployment, stable image publication or live actuator was used. The [acceptance procedure](release.md) covers remaining gates.

## BRIDGE-003

See the [producer fault, operator procedure and acceptance gates](bridge-003.md). Both reviewed branch heads were verified before work. The 85-test BRIDGE-001 baseline passed before edits. The corrected build passed **119 Java tests with zero failures, errors or skips** on Linux amd64 with Temurin 17.0.17 and Maven 3.9.11. No dependency or workflow change.

| Check | Result |
| --- | --- |
| Reproduce the fault | A successful single-space resource between wet and dry became a non-redacted null in the original SQLite file and real SSE replay. The dev.8 reader rejected the page and retained the preceding checkpoint. |
| Parser and ingestion | Empty, mixed Unicode whitespace, control characters, nonblank text preservation, numbers, booleans, typed traits and legitimate redaction passed. The listener tests cover all-invalid interruption, mixed item indices, SQL abort, redelivery and deduplicated projection. |
| Recovery | Full-range detection before age eviction, corruption beyond one page, unknown corruption, v1 migration rollback, stale approval, locked input, existing output, fresh lineage, retained message key, missing history, empty output, in-transaction abort, preserved owner and cumulative exclusions passed. Existing crash, retention, divergence and legacy tests were rerun. |
| Stock broker | In a network-disabled Docker container the 4.9.8 nameserver, broker and producer exercised a separate JVM. A forced failure on mixed item 2 rolled back item 0. On redelivery both valid rows had positive retries. A duplicate added none. The authenticated response bodies before interruption, at the generation gap and during replay were captured privately. Dev.8 parsed them on both Core versions and verified the same cursor/witness boundary and indices 0 and 2 at cursors 5 and 6. |
| Unchanged integration | Python 3.12 with pytest 9.0.3 passed 241 tests and 179 subtests. Compilation passed. Actual Core 2024.6.0 and 2026.12.1 passed the standard runtime and lifecycle checks with the 12-device fixture, legacy Bridge 1.1.2 and the corrected v2 service. These cover entity identity, registry, grouped polling, live identical knocks, incident preservation, denial during recovery, reload and restart. |
| Old-to-new transition | Both real Core environments ran a second scenario against actual Spring servers and SQLite. An outstanding incident and a valid receipt survived an invalid replay page. Offline inspection found seven valid reports and one defective row. The original main file remained byte-identical. The new stream refused the old header with `wrong_stream`. HA refused premature acknowledgment, re-enrolled, replayed seven rows without access effects and retained the incident through dry reconciliation. A separate administrator decision cleared it. A delayed wet then raised an unresolved alarm despite a fresh dry display. |

The extra scenario uses the dev.8 Java fixture's parser and direct append. It supplies synthetic readiness and routes a stable test origin to ephemeral loopback ports. The stock broker test separately exercises the production listener, generation changes and real retry. Its response bodies are passed to the strict reader as a separate test. No live vendor queue, HA OS install, production credentials, account, hardware, cloud quota, firmware priority, real power loss or physical actuator was tested. A Core 2024.6 import cycle in the first additional harness run was fixed by loading Core before the fixture. Both versions passed after that adjustment.

### Repeat in isolation

Use four clean, separate workspaces or build directories. Pin the Bridge and dev.8 SHAs in the [guide](bridge-003.md). The original 1.1.2 service is [382898d7dc570a403491ac2f0f399e9124051738](https://github.com/Darkdragon14/aqara-rocketmq-bridge/tree/382898d7dc570a403491ac2f0f399e9124051738). Build each service with Java 17 and extract each executable JAR with `jar xf` into a different directory. Set the absolute paths below. The two Core environments need their matching frontend and platform extras. Run them sequentially with the HA test port free.

```sh
# From the corrected Bridge checkout
mvn -B -f service/pom.xml clean verify
export HA08_RECOVERY_JAR="$PWD/service/target/aqara-rocketmq-bridge-0.1.0-SNAPSHOT.jar"
export BRIDGE_SOURCE="$PWD"
HA08_CAPTURE_REPLAY=1 bash validation/broker/run.sh
# Use the new private directory printed by the successful run
export HA08_BROKER_EVIDENCE=/path/to/ha08-replay.unique
export HA08_BASE_CLASSES=/path/to/bridge001/BOOT-INF
export HA08_BRIDGE_CLASSES=/path/to/bridge003/BOOT-INF
export HA08_LEGACY_CLASSES=/path/to/legacy112/BOOT-INF

cd /path/to/unchanged-dev8
python -m pytest -q
python -m compileall -q custom_components tests
export PYTHONPATH=.:tests
# Repeat the following with each Core environment's Python
python tests/ha_runtime_smoke.py
python tests/ha_lifecycle_smoke.py
python "$BRIDGE_SOURCE/validation/bridge003.py"
```

The broker script needs a Linux amd64 JDK at JAVA_HOME and local Docker. The capture option stores only synthetic SSE bodies in a new private directory. Treat them as test artifacts, never as public diagnostics. Leaving HA08_BROKER_EVIDENCE unset skips the captured-response comparison. The direct loopback runs still require the three builds for the full matrix. The optional BRIDGE-001 performance benchmark is separate from the default Java suite.

### Security and second review

The public OSV snapshot returned HTTP 403. An offline comparison used [GitHub's reviewed database at 7a4b8635f7d74260eecffa83bdd795613b6035e9](https://github.com/github/advisory-database/tree/7a4b8635f7d74260eecffa83bdd795613b6035e9) and Maven ComparableVersion, including normalized Final suffixes. The 96 runtime coordinates were checked against 7,195 nonwithdrawn Maven advisories. The three Spring 6.2.19 matches documented above remain. Review of the annotated controllers and explicit filter found no use of the affected HTML escaping, functional predicates or fragment rendering. This is version and usage triage. The native library, JRE and operating system need separate image scanning before distribution.

The second pass traced the path from normalization through callback acknowledgment, failed commit, first expiry, full replay, administrative recovery and legacy publication. Exclusions now persist in the recovery transaction and remain visible after restart. A malformed row read at runtime closes the store and fences subsequent expiry. SQL trigger tests verify that failures leave neither half a pair nor a partial copy. No body, owner, token or checkpoint is printed by the recovery tool. The published fork checks are tracked on the draft. The integration fork's pre-existing HACS Issues and Topics failures are independent.
