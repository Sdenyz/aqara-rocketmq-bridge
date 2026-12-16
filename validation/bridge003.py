"""Run in dev.8's offline HA test environment. See docs/ha08/bridge-003.md."""

import asyncio
import hashlib
import json
import os
import runpy
import subprocess
import time
from pathlib import Path
from unittest.mock import patch

from aiohttp import ClientSession
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError


def recover(jar, source, destination):
    """Use the packaged offline CLI only on this synthetic journal."""
    def command(*args):
        return subprocess.run(
            ["java", "-Dloader.main=darkdragon.aqara.bridge.journal.JournalRecovery",
             "-cp", jar, "org.springframework.boot.loader.launch.PropertiesLauncher", *args],
            timeout=30, capture_output=True, check=True, text=True,
        ).stdout

    before = hashlib.sha256((source / "events.db").read_bytes()).digest()
    result = command("inspect", source)
    assert "valid=7 invalid_resource_values=1" in result
    digest = next(line.split("=")[1] for line in result.splitlines() if line.startswith("review_digest="))
    assert "INCOMPLETE COVERAGE" in command("rebuild", source, destination, "--accept-incomplete", digest)
    assert hashlib.sha256((source / "events.db").read_bytes()).digest() == before
    verified = command("inspect", destination)
    assert "valid=7 invalid_resource_values=0" in verified and "previously_excluded=1" in verified


async def check_broker_capture(folder):
    """Feed actual stock broker/Bridge loopback response bodies to dev.8."""
    from custom_components.ha_aqara_devices.reliable_protocol import Session, read_frame

    async def read(name, after, count):
        async def lines():
            for line in (folder / f"{name}.sse").read_bytes().splitlines(keepends=True):
                yield line

        content = lines()
        session = Session(after)
        frames = [session.accept(*await read_frame(content, 3)) for _ in range(count)]
        assert await anext(content, None) is None
        return frames

    hello, prefix = await read("prefix", None, 2)
    assert hello.cut == 4 and prefix.kind == "replay" and len(prefix.rows) == 4
    after = prefix.rows[-1]["checkpoint"]
    gap, = await read("interruption", after, 1)
    assert gap.kind == "gap" and gap.reason == "partial_message" and gap.warning
    assert gap.resume != after and gap.resume.split(":")[2:] == after.split(":")[2:]
    hello, page = await read("backlog", gap.resume, 2)
    assert hello.cut == 6 and page.kind == "replay"
    assert [(r["cursor"], r["item"], r["event"]["value"]) for r in page.rows] == [(5, 0, "1"), (6, 2, "0")]
    assert all(r["retries"] > 0 for r in page.rows)
    print("dev.8 accepted real RocketMQ replay, partial_message gap and both retried siblings")


async def verify(classes, directory, integration, hass: HomeAssistant, entry, admin, alert_id, until, api):
    """Use the HA lifecycle fixture with a stable origin across ephemeral loopback ports."""
    if capture := os.environ.get("HA08_BROKER_EVIDENCE"):
        await check_broker_capture(Path(capture))
    original = Path(directory) / "original"
    restored = Path(directory) / "restored"
    original.mkdir()
    restored.mkdir()
    domain = integration.DOMAIN
    wet = ("fixture-leak-0", "3.1.85", "1")
    dry = ("fixture-leak-0", "3.1.85", "0")
    knock = ("fixture-lock", "13.17.85", "3")
    blank = ("fixture-leak-0", "3.1.85", " ")
    redacted = ("fixture-lock", "13.42.85", "fixture")
    origin = "http://127.0.0.1:1"

    def runtime():
        return hass.data[domain][entry.entry_id]

    async def decide(operation):
        await hass.services.async_call(
            domain, "recover_bridge",
            {"config_entry_id": entry.entry_id, "operation": operation, "confirm": True},
            blocking=True, context=admin,
        )

    async def setup(client, address):
        assert address.startswith("http://127.0.0.1:")

        class Loopback:
            def get(self, url, **options):
                assert url in {origin + "/v2/events", origin + "/v2/health"}
                return client.get(address + url.removeprefix(origin), **options)

        with patch.object(integration.aiohttp_client, "async_get_clientsession", return_value=Loopback()):
            assert await hass.config_entries.async_reload(entry.entry_id)
        return runtime()["bridge_manager"]

    async with fixture.java_fixture(os.environ["HA08_BASE_CLASSES"], original) as (address, send), ClientSession() as client:
        await send(fixture.report("prefix", [wet]))
        hass.config_entries.async_update_entry(
            entry, data={**entry.data, "bridge_url": origin}, options={**entry.options, "bridge_transport": "v2"},
        )
        bridge = await setup(client, address)
        await until(lambda: bridge.diagnostics()["replayed_occurrences"] == 1)
        saved = bridge._journal.delivery.checkpoint
        assert saved and hass.states.is_state(alert_id, "on")
        assert await hass.config_entries.async_unload(entry.entry_id)
        await send(fixture.report("mixed", [wet, blank, dry, knock, knock, redacted]))
        await send(json.dumps({
            "msgType": "spec_report", "msgId": "typed", "data": [
                {"statusCode": 0, "deviceId": "fixture", "endpointId": 1, "functionCode": "a",
                 "traitCode": "b", "value": {"items": [True, "", 1]}},
            ],
        }))
        bridge = await setup(client, address)
        await until(lambda: bridge.diagnostics()["recovery_reason"] == "protocol_error")
        assert bridge.delivery_blocked and bridge._journal.delivery.checkpoint == saved
        assert bridge.diagnostics()["unique_occurrences"] == 0
        assert await hass.config_entries.async_unload(entry.entry_id)

    await asyncio.to_thread(recover, os.environ["HA08_RECOVERY_JAR"], original / "journal", restored / "journal")
    async with fixture.java_fixture(classes, restored) as (address, send), ClientSession() as client:
        async with client.get(address + "/v2/health", headers={"Authorization": "Bearer synthetic"}) as response:
            stats = (await response.json())["journal"]
            assert stats["excludedInvalidOccurrences"] == 1 and not stats["invalidHistory"]
        bridge = await setup(client, address)
        await until(lambda: bridge.diagnostics()["recovery_reason"] == "wrong_stream")
        assert bridge._journal.delivery.checkpoint == saved and bridge.delivery_blocked
        try:
            await decide("acknowledge")
        except HomeAssistantError:
            pass
        else:
            raise AssertionError("Recovery accepted the wrong administrative decision")
        await decide("reenroll")
        await until(lambda: bridge.diagnostics()["replayed_occurrences"] == 7)
        assert bridge._journal.delivery.previous == saved
        assert bridge._journal.delivery.checkpoint != saved
        assert hass.states.is_state(alert_id, "on") and bridge.delivery_blocked
        assert "live_door_event" not in runtime()["a100_pro_coordinators"]["fixture-lock"].data
        assert runtime()["scene_notifications"].diagnostics()["registry_size"] == 5
        await bridge._poller.poll_due(time.monotonic() + 3600)
        assert bridge.diagnostics()["reconciled"] and bridge.delivery_blocked
        await decide("acknowledge")
        await until(lambda: hass.states.is_state(alert_id, "off"))
        assert not bridge.delivery_blocked
        late = json.loads(fixture.report("delayed", [wet]))
        late["data"][0]["time"] -= 120_000
        await send(json.dumps(late))
        await send(fixture.report("fresh-dry", [dry]))
        await until(lambda: bridge.diagnostics()["unique_occurrences"] == 9)
        assert bridge.delivery_blocked and hass.states.is_state(alert_id, "on")
        assert bridge.diagnostics()["current_leaks"]["dry"] == 8
        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_stop(force=True)
        api.res_write.assert_not_awaited()
        print("BRIDGE-003 passed: strict refusal, offline copy, wrong_stream, re-enrollment, replay and delayed wet")


if __name__ == "__main__":
    # Load Core before the fixture to avoid a loader/storage cycle on 2024.6.
    import bridge_wire_smoke as fixture

    # Supply only a new test scenario to the unmodified dev.8 lifecycle harness.
    if not __debug__:
        raise RuntimeError("Validation requires Python assertions")
    for variable in ("HA08_BASE_CLASSES", "HA08_BRIDGE_CLASSES", "HA08_RECOVERY_JAR"):
        if not Path(os.environ[variable]).is_absolute():
            raise ValueError(f"Set {variable} to an absolute path")
    with patch.object(fixture, "verify", verify):
        runpy.run_path(str(Path(fixture.__file__).with_name("ha_lifecycle_smoke.py")), run_name="__main__")
