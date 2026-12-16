# HA08 development channel and hardware acceptance

## Unreleased changelog

[BRIDGE-003](bridge-003.md) on `ha08/bridge-contract-recovery` corrects admission of blank resource values, fences affected histories and adds an offline, explicitly approved rebuild. The pinned dev.8 reader and the add-on manifests are unchanged. The new [compatibility matrix and HA OS checklist](bridge-003.md#compatibility-and-isolated-ha-os-checklist) extend the earlier BRIDGE-001 evidence below. No image is published.

BRIDGE-001 adds transactional local occurrence retention, authenticated resumable SSE, recovery indications, stage diagnostics and an isolated development manifest. The upstream Java package, Apache 2.0 license, attribution, group, wildcard topic, timestamp offset policy, mainland China defaults and legacy routes remain. The listener now filters failed/malformed reports before the legacy count and refuses to acknowledge uncertain storage. Public error details are sanitized. Startup requires a private journal and a loadable SQLite library. Legacy snapshots still consolidate and are volatile.

| Bridge | HA client | Status |
|---|---|---|
| Upstream 1.1.2 | Aqara Devices Extended 1.5.3-dev.7 | User-reported operational baseline, latest-value legacy delivery only. Preserve the existing installation. |
| Upstream 1.2.0-beta.4 | Upstream 1.5.0-beta-u200-push.4 | Pair named in release notes. Includes traits and diagnostics. No journal. |
| HA08 development | Extended 1.5.3-dev.7 | Legacy HTTP contract checked locally. The add-on needs hardware acceptance. dev.7 cannot consume v2 history. |
| HA08 development | Future version with durable v2 support | [Proposed client contract](protocol.md). No deployed integration or automation in this change. |

## Packaging and channels

Use a dedicated future Sdenyz installer repository, for example `Sdenyz/ha08-addons`, after acceptance. Its root repository.yaml should name Sdenyz as maintainer. Copy **only** `addon/ha08-bridge-dev/config.yaml` and matching fork-specific documentation into its development directory. Do not use this source fork or the inherited stable/beta manifests as the installer. They describe the original author's releases. The proposed DEV slug is `ha08_bridge_dev`. Its manual boot setting and experimental stage keep it separate. Neither its images nor an installer repository have been published.

The add-on image is built from the repository root using `addon/aqara-rocketmq-bridge/Dockerfile` and the HA Debian Bookworm build base matching the target architecture. The Maven stage runs natively on the builder. The final stage uses a target-platform Java 17 runtime. The entrypoint reads six validated options from `/data/options.json` with jq, creates a private journal, drops supplementary groups, switches to UID/GID 10001 and sets no-new-privileges. It needs no HA configuration mount, Supervisor API access, host network, Docker socket or device access. Port 8080 is internal by default. Use the address assigned by Supervisor to the installed slug. Do not expose the stream publicly.

For a disposable amd64 smoke test on a nonproduction Linux Docker builder, run

```sh
docker build --build-arg BUILD_FROM=ghcr.io/home-assistant/amd64-base-debian:bookworm \
  -f addon/aqara-rocketmq-bridge/Dockerfile -t ha08-validation:dev .
bash validation/addon-restart.sh ha08-validation:dev
```

The smoke test disables RocketMQ and uses only synthetic options. For standalone Docker, build the branch locally with `docker/Dockerfile`, supply the same six environment variables through protected runtime configuration and mount a persistent volume at `/data`. Preserve ownership of its `ha08-journal` subdirectory. Keep it on a private network. The upstream compose example refers to upstream images and a tunnel. It is unrelated to DEV installation.

## Future migration and rollback

1. Require an operator-approved maintenance window with independent native alarms operational. Keep current incident state. Record installed versions, slug, endpoint, region, credentials source and monitoring state privately. Back up the existing add-on and integration. Install a reviewed DEV version without starting it. Never let two instances share the live account/group at once.
2. Transfer the existing `app_id`, `app_key`, `key_id`, `bridge_token`, `mq_namesrv_addr` and `bridge_public_url` privately. Default mainland nameserver remains `3rd-subscription.aqara.cn:9876`. The public URL is configuration metadata, not a webhook. Use the internal endpoint. Stop the old consumer and disable its automatic restart before starting the candidate.
3. Check HTTP status, broker response, registration and assignment separately. Verify real reception, successful parse, commit, authorized stream and subscription using an approved benign event. Redirect HA only after these checks. Record a migration gap and reconcile current observations. dev.7 remains legacy. Do not interpret a successful snapshot as a safety clearance.
4. For later same-slug upgrades, stop or use Supervisor's cold backup, include the app and HA state, encrypt the archive and verify restore in isolation. The [Supervisor implementation](https://github.com/home-assistant/supervisor/blob/main/supervisor/apps/app.py) includes the app data tree. [App configuration](https://developers.home-assistant.io/docs/apps/configuration/) defines cold shutdown and persistent /data. The directory contains sensitive options, database, marker and any SQLite sidecars. Never copy just the main file from a running instance. Cold backup interrupts consumption and requires subsequent recovery.
5. Upgrade in place. Check the same stream, a new generation, supported schema version, valid old witness and monotonic latest cursor. Reconcile after the generation boundary. Cross-slug migration does not inherit another add-on's volume. Uninstalling may destroy it.
6. If validation fails, stop DEV first. Preserve its data and alerts. Roll back a compatible image against the same data only if it understands the schema. Otherwise restore the previous cold backup and matching image together. For a return to original stable, start the preserved original add-on alone and restore its HA endpoint. Broker offsets may already have advanced. Treat the whole interval as uncertain even after a successful rollback. Never auto-clear leak protection or perform a valve action.

## Distribution and upstream sync

* Keep `main` as the upstream mirror. All custom work stays on `ha08/bridge-reliability`. Use a fork-local draft for review, leave it unmerged. The audited base is `565413e4fdd425757f13ecbb68bb363eaab6fab0`.
* Before any future sync, fetch upstream main and inspect the range, especially workflows, parser, listener, health fields, add-on mounts and Dockerfiles. Merge the reviewed upstream SHA into the working branch on a clean tree. Preserve the separation between latest state and occurrences. Run the full suite, broker harness, migration fixtures, container smoke tests and benchmark again. Record the new upstream SHA and client matrix in the changelog. Keep fork-only distribution changes independent of any future upstream proposal.
* On this branch the inherited GHCR prepare/build and Pages build jobs are guarded by the original repository identity. Dependent jobs skip with them. Push and PR validation uses read permissions, no custom secrets and no image pushes. **The untouched mirror still contains the original workflows.** Before any future main push or version tag, separately review and authorize publishing controls on the mirror. No main change, tag, release, Pages deployment or repository administration is part of this work.
* If distribution is approved later, use a separate manual, protected build from a reviewed commit and verify image provenance, architecture, vulnerability report, manifest, signatures, upgrade and rollback before promoting. Publish only fork-owned `ghcr.io/sdenyz/ha08-bridge-dev-{arch}` images with unique prerelease versions for DEV. Update only the matching installer manifest after verifying both architectures. Reserve a distinct `ha08_bridge` slug and `ghcr.io/sdenyz/ha08-bridge-{arch}` for an independently approved stable channel. Never alias development builds to stable/latest or overwrite upstream names.

## Hardware acceptance gates

Use a disposable HA OS VM and isolated test project first. No production test is authorized by this document. Keep native Aqara and independent household protection operational throughout. No remote unlocking, alarm suppression or valve operation.

1. Verify cold backup and restore, planned restart, abrupt VM stop, same-slug upgrade, disk pressure, clean rollback and replacement on real Supervisor storage. On amd64 and aarch64 verify SQLite native loading, permissions, WAL recovery, journal high water and explicit gaps. Verify the Proxmox storage stack honors flushes before relying on durability.
2. On an approved test installation use one consumer with the China mainland region. Confirm registration, assignment, accepted subscriptions, actual message reception and dev.7 parsing. Verify delivery with an M1S first-generation hub, leak sensors, curtain state and passive A100 Pro reports. Use approved non-destructive sensor tests and recorded synthetic occurrence sequences. Never infer sensor failure from silence.
3. Run wet/dry inside one batch period, delayed wet after dry, two identical knocks and several M1S status/parameter changes. Compare source IDs and indexes available at the callback to journal cursor order and HA incident state. Require either a complete retained sequence or a visible gap. Replayed lock reports must produce no household actions. Replayed dry and unknown intervals must leave protective state unresolved.
4. Disconnect HA, interrupt the broker connection, restore an older database and pass retention. Confirm reconnection, explicit recovery, group polling budgets, no unknown-to-safe transition, restart-safe checkpoints and no duplicated effects. A laboratory broker cannot prove vendor retry or subscription persistence.
5. Measure on the target N150 for at least 24 hours with representative bursts, idle intervals and multiple readers. Log aggregate latency percentiles, CPU, RSS, storage growth, write volume, observed rates, API usage and lag without private payloads. Compare against the same host's legacy baseline. Require no extra normal Open API requests, bounded resources, no unexplained loss and a tested rollback before considering a stable channel.

The recommended next integration task is a read-only v2 ingestion and incident checkpoint implementation with crash-injection tests, explicit degraded fallback and reconciliation. Review any downstream automation separately after hardware acceptance.
