# BRIDGE-003 · Resource values and recovery of affected journals

**Unreleased.** This procedure is for a disposable, isolated test installation. Preserve the installed 1.1.2 Bridge and Aqara Devices Extended dev.7. Keep native Aqara and independent Ajax protection active. No valve, lock, alarm, scene or account change is part of this correction.

The development branch `ha08/bridge-contract-recovery` starts at [BRIDGE-001 d68264ed117963cebd432c930a9ed156e46e2414](https://github.com/Sdenyz/aqara-rocketmq-bridge/tree/d68264ed117963cebd432c930a9ed156e46e2414). The unchanged reader is [BRIDGE-002 dev.8 790c109c80f3f08721baeec324e70fcc244c8132](https://github.com/Sdenyz/ha-aqara-devices/tree/790c109c80f3f08721baeec324e70fcc244c8132). See the [wire contract](protocol.md), [client recovery decisions](https://github.com/Sdenyz/ha-aqara-devices/blob/790c109c80f3f08721baeec324e70fcc244c8132/docs/ha08-bridge-002.md#recovery-decisions) and [isolated validation](validation.md#bridge-003).

## Fault and correction

A success status and a non-null input field passed `parseDetailed`. For a scalar resource, `text(item, "value")` subsequently converted a blank to Java null. The parser built the event anyway. `Report.from` correctly identified an ordinary resource as non-sensitive but accepted the null. SQLite stored the projection, and replay faithfully emitted `"value":null,"redacted":false`. A valid wet and dry alongside that occurrence could remain behind the dev.8 page validation barrier indefinitely.

The repository's [resource example](../index.md) and existing fixtures use real scalar values. The linked Aqara Message Push documentation returned HTTP 403 during review. We found no evidence authorizing a blank as dry, zero, missing state or a credential redaction. The pinned client requires a nonblank resource string. This decision applies to the Bridge contract and makes no claim about every vendor resource.

* Check the normalized value **before** assigning its original index to the accepted list. Preserve surrounding whitespace on a nonblank string. Keep scalar number and boolean conversion. Match the client's whitespace set, including control separators, NEL, figure space and both nonbreaking spaces. A zero-width space is outside this set.
* Keep types on `spec_report`, including false, zero, arrays, objects, empty text and whitespace text. Raw null still fails admission. Keep deliberate redaction for known sensitive resources and traits. A redacted null remains valid and carries no usable state.
* For an all-invalid supported message the listener counts the rejection, rotates generation with `invalid_payload` and finishes that poison message. For a mixed message it commits the valid siblings together with their original item numbers, rotates generation with `partial_message` and publishes only accepted siblings to legacy. A retained duplicate does not add rows. Rejection counters count attempts, including retries. Storage failures request broker redelivery. The old replay position remains subject to retention.
* Check the projection at construction, during the startup transaction before expiry and again before sending a page. An unreadable projection never permits a later row in that page to be acknowledged. The corrected server keeps existing SSE event names, reason codes, IDs and API version. The client still decides when an occurrence is durably processed.

## When the existing database is affected

A clean v2 database keeps its stream, positions, witnesses, keys and original expiry. A clean v1 upgrades transactionally. At startup the Bridge validates the retained range including old rows due for expiry. If validation finds a defective report it closes the store, blocks the consumer and sets `journal.invalidHistory=true` in authenticated `/v2/health`. Journal availability and writability are false. A v2 request gets terminal `journal_unavailable` with no offered boundary. The public health endpoint is degraded. If the defect first appears during replay the reader also stops at the failed page. Unavailable counters cannot establish that a database is empty.

**Do not wait for expiry, edit rows, advance HA's checkpoint, erase a marker or switch to Legacy as a recovery bypass.** A null has no recoverable value. Inserting a substitute, turning it into a credential redaction or leaving a cursor hole would violate the reader contract. Rewriting the old history under its previous tokens could make a restored checkpoint attest to a different occurrence.

The offline tool handles only structurally recognizable, non-redacted resource reports whose stored value is explicitly null or blank. It refuses unrelated corruption, unknown versions, inconsistent redaction, missing fields, a noncontiguous range and unsupported metadata. Preserve those journals for a separate investigation. The tool reads a stopped copy under the Bridge file lock using a read-only SQL connection. SQLite can still use coordination sidecars. It never launches Spring, RocketMQ or a network listener.

### Isolated recovery procedure

1. Disable dependent automations. Record alarms and current physical evidence independently. Stop both applications, prevent automatic restart and preserve encrypted cold backups of **all** HA configuration and the **whole** Bridge directory, including `journal.lock`, the database and any WAL/SHM files. Never copy a live main database alone. Keep the originals offline. Use a second, complete working copy on local POSIX storage with a private 0700 directory and the correct owner. Keep ample room for both copies, a new database, its WAL and backups. Do not point the tool at production.
2. Build the reviewed code with Java 17 using `mvn -B -f service/pom.xml clean verify`. On the isolated host set paths to the resulting JAR, stopped working copy and a **nonexistent** destination outside the source, under a trusted private parent. Inspect first.

```sh
JAR=/lab/build/aqara-rocketmq-bridge-0.1.0-SNAPSHOT.jar
SOURCE=/lab/cold-copy
NEW=/lab/candidate
review_journal() {
  java -Dloader.main=darkdragon.aqara.bridge.journal.JournalRecovery \
    -cp "$JAR" org.springframework.boot.loader.launch.PropertiesLauncher "$@"
}
review_journal inspect "$SOURCE"
```

3. Review `previously_evicted`, `valid`, `invalid_resource_values`, `previously_excluded` and the private `review_digest`. Verify the project, source, backup lineage, counts and native incident history independently. The digest binds this decision to the inspected metadata and every retained row, including rejected ones. It provides a stale-review check. It is neither authentication nor proof of a genuine backup. If the invalid count is zero, keep the clean journal. **Stop** if evidence is incomplete for the decision, the inspection fails or another error is suspected.
4. Only after an authorized reviewer explicitly accepts incomplete coverage, supply that inspection's digest locally. Do not automate acceptance.

```sh
REVIEW_DIGEST='replace-with-the-reviewed-digest'
review_journal rebuild "$SOURCE" "$NEW" --accept-incomplete "$REVIEW_DIGEST"
review_journal inspect "$NEW"
```

5. Require exit status zero from both commands, the same valid count, zero remaining malformed resource values and the expected cumulative exclusions. The original copy retains the excluded reports and their witnesses for investigation. The new private directory contains a different stream and fresh witnesses. The import keeps every valid row in source order with the same projection, message key, item, reception time, source time and retry count. New cursors start at 1. An empty result is possible and still requires explicit review. Only the local storage-age clock restarts at import, so the previous age cannot immediately evict these rows. This extends local retention for the imported data. Secure and manage the archived copies separately.
6. Review the new stream in isolation. Use the same owner binding and the default 50,000 row / seven-day limits. Start promptly and avoid retention pressure before replay. Use one authorized test consumer. A changed account or endpoint must be investigated first. Verify `journal.available`, `journal.writable`, `journal.excludedInvalidOccurrences`, the expected range, actual broker status and subscription status. The durable exclusion count remains visible across restarts. It records lost historical information even after an operator resolves today's incidents.
7. The old header receives `wrong_stream`. Verify the change first. Use the dev.8 direct administrator **reenroll** operation to request the new floor. A changed endpoint may require a separate configuration decision. First enrollment gets `bootstrap`. If the floor has expired, review `retention` independently. Never copy an offered floor into HA's processed checkpoint. Require complete available replay, no historical access effects, current subscriptions and grouped reconciliation. A previous wet may be reported again under the new stream. Treat it as evidence requiring review. No administrator action in this tool updates HA storage.
8. Confirm physical safety at all locations. Verify native alarms independently. Use **acknowledge** only after all dev.8 conditions pass and the operator accepts the unknown interval. A dry API result, replayed dry, quiet stream or restored copy cannot resolve an incident by itself. Keep downstream automation disabled throughout acceptance.

### Boundaries and rollback

The fresh v2 destination stores an optional single-row `recovery` table with the cumulative excluded count, committed in the same transaction as the copied events and high water. The source schema stays unchanged. The tool checks the digest again during import, revalidates the output range, closes SQLite, syncs the staging directory, atomically renames it and syncs its parent. On any error or crash, preserve all copies, including hidden staging directories. Never activate a staging directory. An error after rename may leave a complete candidate with uncertain sync. Reinspect independently and, if necessary, rebuild to a new name from the preserved source. Filesystem barriers, host caches and actual power-loss recovery need hardware validation. No automatic deletion or in-place repair occurs.

For rollback stop the candidate and preserve its latest data, HA incident state and any subsequent events. Keep the original and new histories separate. Restore only a verified matching image, volume and configuration pair after a supervised comparison of incidents and broker offsets. An older affected image can reproduce the poison row. Never use it to certify coverage. If returning to the original 1.1.2/dev.7 test pair, restore its preserved endpoint and files with only one consumer active. Treat the entire intervening period as uncertain. Never overwrite newer unresolved alarms with an older dry backup. The [release guide](release.md) covers the installation boundary.

## Compatibility and isolated HA OS checklist

| Pair | Acceptance evidence |
| --- | --- |
| Installed 1.1.2 with dev.7 | Existing operator baseline, untouched. No production verification. |
| 1.1.2 with dev.8 Legacy | Both Core loopbacks passed. No journal or intermediate delivery guarantee. |
| BRIDGE-001 with dev.8 v2 | Original blank projection reproduced. The strict reader retained its previous checkpoint. |
| BRIDGE-003 with legacy reader | Routes, snapshot, batch and health regression tests pass. The corrected ingester excludes invalid values. A dev.7 hardware run is outstanding. |
| BRIDGE-003 with dev.8 v2 | Core 2024.6.0 and 2026.12.1 exercised old and new Java services, SQLite, SSE, explicit re-enrollment and persistent incidents. Hardware remains unverified. |

Use a disposable HA OS VM, isolated test devices and an independent test project in a separately approved window. Apply the [hardware gates](release.md#hardware-acceptance-gates) and these additional checks.

- [ ] Verify Supervisor cold backups, restore, a private volume, ownership, available space, SQLite native loading and clock sync. Test a failed upgrade, abrupt VM shutdown, read-only/full storage and rollback on disposable copies. Measure startup scan duration under a full journal.
- [ ] Compare all registry IDs with the bench baseline, including eight leak channels, M1S China, two curtains, read-only A100 Pro, existing scenes and grants. Confirm no motion or sound on setup. Keep the independent protection layers active.
- [ ] Exercise approved isolated sensor tests, rapid wet/dry, delayed wet, offline wet, replayed dry, duplicate knocks and native alarm priority. Require visible historical alarms and zero replay-triggered household actions. Check notification denial during uncertain delivery and before dispatch.
- [ ] On synthetic journals repeat mixed blank rejection, transaction abort, redelivery, restart, retention, divergent restore and the reviewed rebuild. Require stable original evidence, fresh lineage, explicit recovery and no automatic clearing. Check aggregate diagnostics without exporting credentials or raw IDs.
- [ ] Soak on the intended N150/Proxmox stack for at least 24 hours. Compare API counts, the 300-second grouped schedule, storage pressure, replay lag, memory and alarm evidence. Stop on any unexplained loss, identity drift or unsafe transition. Require independent sign-off before any production decision.
