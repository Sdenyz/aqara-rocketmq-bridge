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
