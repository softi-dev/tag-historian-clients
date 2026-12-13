"""The loads' event entities: what Tag Historian said of a run, fired once.

Every event here is an entry of ``GET /api/loads/runs/feed`` as the API gives
it; the integration works nothing out. So the tests are about the edges: a
run fired once across polls, reloads and restarts; the cursor saved before
anything is fired; a load's entity kept through a rename and gone with the
load; and a poll that never holds up the readings.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.setup import async_setup_component
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian.api import (
    TagHistorianAuthError,
    TagHistorianClient,
    TagHistorianConnectionError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import (
    CONF_API_KEY,
    CONF_ENTITIES,
    CONF_HOST,
    CONF_MIN_INTERVAL,
    DOMAIN,
    STORAGE_KEY_RUNS,
)
from custom_components.tag_historian.runs import (
    EVENT_TYPES,
    RUNS_MOST_PAGES,
    RUNS_POLL_SECONDS,
    RUNS_SLOWEST_POLL_SECONDS,
    parse_event,
    parse_load,
)

from .conftest import make_client

CLIENT_PATH = "custom_components.tag_historian.TagHistorianClient"
FEED_URL = "https://api.taghistorian.com/api/loads/runs/feed"

POWER = "sensor.house_power"
HEATER = "0a0a0a0a-0000-4000-8000-000000000001"
CHARGER = "0b0b0b0b-0000-4000-8000-000000000002"
RUN = "1c1c1c1c-0000-4000-8000-000000000003"
OTHER_RUN = "2d2d2d2d-0000-4000-8000-000000000004"

HEATER_ENTITY = "event.water_heater_run"
CHARGER_ENTITY = "event.car_charger_run"


def load(load_id: str = HEATER, name: str = "Water heater") -> dict:
    return {"loadId": load_id, "name": name, "tagName": POWER, "units": "W"}


def said(kind: str = "finished", load_id: str = HEATER, run_id: str = RUN, **changes) -> dict:
    """One entry as the API answers it: a run of an hour that used 2.4 kWh."""
    event = {
        "seq": 7,
        "kind": kind,
        "at": "2026-12-13T10:12:00Z",
        "runId": run_id,
        "loadId": load_id,
        "startAt": "2026-12-13T08:30:00Z",
        "endAt": "2026-12-13T09:30:00Z",
        "durationSeconds": 3600.0,
        "energy": 2400.0,
        "energyKwh": 2.4,
        "end": "step",
        "endClear": True,
    }
    event.update(changes)
    return event


def answer(
    cursor: str,
    *events: dict,
    loads: list[dict] | None = None,
    poll: int = 300,
    more: bool = False,
    reset: bool = False,
) -> dict:
    return {
        "asOf": "2026-12-13T10:12:00Z",
        "pollSeconds": poll,
        "cursor": cursor,
        "reset": reset,
        "more": more,
        "loads": [load()] if loads is None else loads,
        "events": list(events),
    }


def make_entry(hass: HomeAssistant, entities: list[str] | None = None) -> MockConfigEntry:
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "api.taghistorian.com", CONF_API_KEY: "not-a-real-key"},
        options={CONF_ENTITIES: entities or [], CONF_MIN_INTERVAL: 10},
        unique_id="11111111-2222-3333-4444-555555555555",
    )
    entry.add_to_hass(hass)
    return entry


async def set_up(hass: HomeAssistant, entry: MockConfigEntry, client) -> None:
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.LOADED


async def reload(hass: HomeAssistant, entry: MockConfigEntry, client) -> None:
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.LOADED


async def poll_again(hass: HomeAssistant, freezer, seconds: int = RUNS_POLL_SECONDS) -> None:
    """Let ``seconds`` pass, and whatever was due in them run."""
    freezer.tick(timedelta(seconds=seconds))
    async_fire_time_changed(hass)
    await hass.async_block_till_done()


def cursors(client) -> list[str | None]:
    """The cursor of every read so far, in order."""
    return [call.args[0] for call in client.async_get_run_feed.await_args_list]


def fired(hass: HomeAssistant, entity_id: str) -> list:
    """Every event the entity fires from here on, as the state it left.

    Each is a state change Home Assistant tells of, also when two are fired
    in the same millisecond and so carry the same time on a Home Assistant
    that does not move the second one on. Coming back after a reload, or from
    unavailable, is no event.
    """
    seen: list = []

    @callback
    def _changed(event) -> None:
        old = event.data.get("old_state")
        new = event.data.get("new_state")
        if (
            event.data.get("entity_id") == entity_id
            and old is not None
            and old.state != "unavailable"
            and new is not None
            and "run_id" in new.attributes
        ):
            seen.append(new)

    hass.bus.async_listen("state_changed", _changed)
    return seen


# ---- The entity ----------------------------------------------------------------


async def test_a_load_has_an_event_entity_and_a_finished_run_is_fired_on_it(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)

    await set_up(hass, entry, client)

    state = hass.states.get(HEATER_ENTITY)
    assert state is not None
    assert state.state == "unknown", "nothing from before the integration asked is fired"
    assert state.name == "Runs: Water heater"
    assert state.attributes["event_types"] == ["run_finished", "run_revised", "run_withdrawn"]
    assert cursors(client) == [None]
    registered = er.async_get(hass).async_get(HEATER_ENTITY)
    assert registered.unique_id == f"{entry.entry_id}_load_run_{HEATER}"

    client.async_get_run_feed.return_value = answer("7", said())
    await poll_again(hass, freezer)

    assert cursors(client) == [None, "6"]
    state = hass.states.get(HEATER_ENTITY)
    assert state.state not in ("unknown", "unavailable")
    assert state.attributes["event_type"] == "run_finished"
    assert state.attributes["run_id"] == RUN
    assert state.attributes["start"] == "2026-12-13T08:30:00+00:00"
    assert state.attributes["end"] == "2026-12-13T09:30:00+00:00"
    assert state.attributes["duration"] == 3600.0
    assert state.attributes["energy_kwh"] == 2.4
    assert state.attributes["end_kind"] == "step"
    assert state.attributes["end_clear"] is True
    assert "replaces" not in state.attributes


async def test_a_run_is_fired_once_however_often_the_feed_is_asked(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    events = fired(hass, HEATER_ENTITY)

    client.async_get_run_feed.return_value = answer("7", said())
    await poll_again(hass, freezer)
    client.async_get_run_feed.return_value = answer("7")
    await poll_again(hass, freezer)
    await poll_again(hass, freezer)

    assert len(events) == 1
    assert cursors(client) == [None, "6", "7", "7"]


async def test_a_revised_and_a_withdrawn_run_are_fired_as_what_they_are(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    events = fired(hass, HEATER_ENTITY)

    client.async_get_run_feed.return_value = answer(
        "9",
        said(),
        said("revised", run_id=OTHER_RUN, replaces=RUN, energyKwh=2.6, end="floor", endClear=False),
        said("withdrawn", run_id=OTHER_RUN),
    )
    await poll_again(hass, freezer)

    assert [state.attributes["event_type"] for state in events] == [
        "run_finished",
        "run_revised",
        "run_withdrawn",
    ]
    revised = events[1].attributes
    assert revised["run_id"] == OTHER_RUN
    assert revised["replaces"] == RUN
    assert revised["energy_kwh"] == 2.6
    assert revised["end_kind"] == "floor"
    assert revised["end_clear"] is False


# ---- Once, across reloads and restarts -----------------------------------------


async def test_the_cursor_is_kept_across_a_reload_so_a_run_is_not_fired_again(
    hass: HomeAssistant, hass_storage, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    client.async_get_run_feed.return_value = answer("7", said())
    await poll_again(hass, freezer)
    last_fired = hass.states.get(HEATER_ENTITY).state

    key = STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)
    assert hass_storage[key]["data"]["cursor"] == "7"
    assert [saved["loadId"] for saved in hass_storage[key]["data"]["loads"]] == [HEATER]

    client.async_get_run_feed.reset_mock()
    client.async_get_run_feed.return_value = answer("7")
    events = fired(hass, HEATER_ENTITY)
    await reload(hass, entry, client)

    assert cursors(client) == ["7"], "it reads on from where it was, not from the start"
    assert events == []
    state = hass.states.get(HEATER_ENTITY)
    assert state.state == last_fired, "the entity is back with the event it last fired"
    assert state.attributes["run_id"] == RUN


async def test_after_a_restart_the_entities_are_back_at_once_before_the_feed_answers(
    hass: HomeAssistant, hass_storage
) -> None:
    entry = make_entry(hass)
    hass_storage[STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)] = {
        "version": 1,
        "minor_version": 1,
        "key": STORAGE_KEY_RUNS.format(entry_id=entry.entry_id),
        "data": {"cursor": "41", "loads": [load(), load(CHARGER, "Car charger")]},
    }
    client = make_client()
    never = asyncio.Event()

    async def _hangs(cursor):
        await never.wait()

    client.async_get_run_feed.side_effect = _hangs

    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await asyncio.sleep(0)

    assert hass.states.get(HEATER_ENTITY) is not None
    assert hass.states.get(CHARGER_ENTITY) is not None
    assert cursors(client) == ["41"]

    never.set()
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_the_cursor_is_saved_before_the_run_is_fired(
    hass: HomeAssistant, hass_storage, freezer
) -> None:
    """A Home Assistant that stops in between has lost the event, not kept it to fire twice."""
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    key = STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)
    saved_when_fired: list[str] = []

    @callback
    def _changed(event) -> None:
        if event.data.get("entity_id") == HEATER_ENTITY:
            saved_when_fired.append(hass_storage[key]["data"]["cursor"])

    hass.bus.async_listen("state_changed", _changed)
    client.async_get_run_feed.return_value = answer("7", said())
    await poll_again(hass, freezer)

    assert saved_when_fired == ["7"]


async def test_a_save_that_fails_fires_nothing_and_the_same_cursor_is_asked_again(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    events = fired(hass, HEATER_ENTITY)

    client.async_get_run_feed.return_value = answer("7", said())
    with patch(
        "custom_components.tag_historian.runs.Store.async_save", side_effect=OSError("disk full")
    ):
        await poll_again(hass, freezer)
    assert events == []

    await poll_again(hass, freezer, RUNS_SLOWEST_POLL_SECONDS)
    assert cursors(client)[-1] == "6", "the cursor that was not saved was not moved"
    assert len(events) == 1


async def test_removing_the_entry_forgets_the_cursor(hass: HomeAssistant, hass_storage) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    key = STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)
    assert key in hass_storage

    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_remove(entry.entry_id)
        await hass.async_block_till_done()

    assert key not in hass_storage


# ---- The README's automation ----------------------------------------------------


def readme_automation(entity_id: str = HEATER_ENTITY) -> dict:
    """The automation of the README's section on these events, as it is written there.

    Its trigger and conditions are the README's own; the action is one the
    test can count, and the entity the one the test is about.
    """
    readme = (Path(__file__).parent.parent / "README.md").read_text(encoding="utf-8")
    section = readme.split("## When a load finishes a run, as events", 1)[1]
    example = section.split("```yaml", 1)[1].split("```", 1)[0]
    automation = yaml.safe_load(example)["automation"][0]
    assert automation["trigger"] == [{"platform": "state", "entity_id": HEATER_ENTITY}]
    automation["trigger"][0]["entity_id"] = entity_id
    automation["action"] = [
        {"service": "test.ran", "data": {"run": "{{ trigger.to_state.attributes.run_id }}"}}
    ]
    return automation


async def set_up_readme_automation(hass: HomeAssistant, entity_id: str = HEATER_ENTITY) -> list[str]:
    """Have the README's automation run, and return the list its runs land in."""
    ran: list[str] = []

    async def _ran(call) -> None:
        ran.append(call.data["run"])

    hass.services.async_register("test", "ran", _ran)
    # Home Assistant copies its own blueprints into the configuration folder
    # when automations are set up; the tests' folder is not theirs to write.
    with patch("homeassistant.components.blueprint.models.DomainBlueprints.async_populate"):
        assert await async_setup_component(
            hass, "automation", {"automation": [readme_automation(entity_id)]}
        )
        await hass.async_block_till_done()
    return ran


async def test_the_readme_automation_runs_once_for_a_run_through_a_failed_read(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    ran = await set_up_readme_automation(hass)

    client.async_get_run_feed.return_value = answer("7", said())
    await poll_again(hass, freezer)
    assert ran == [RUN]
    told = hass.states.get(HEATER_ENTITY)

    client.async_get_run_feed.side_effect = TagHistorianConnectionError("no answer")
    await poll_again(hass, freezer)
    assert hass.states.get(HEATER_ENTITY) == told, "the last event stays what was last said"

    client.async_get_run_feed.side_effect = None
    client.async_get_run_feed.return_value = answer("7")
    await poll_again(hass, freezer, 2 * RUNS_POLL_SECONDS)
    assert cursors(client)[-2:] == ["7", "7"], "the read failed, and was made again"
    assert ran == [RUN]


async def test_the_readme_automation_does_not_run_again_after_a_reload_or_a_rename(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    ran = await set_up_readme_automation(hass)
    client.async_get_run_feed.return_value = answer("7", said())
    await poll_again(hass, freezer)
    assert ran == [RUN]

    client.async_get_run_feed.return_value = answer("7")
    await reload(hass, entry, client)
    assert hass.states.get(HEATER_ENTITY).attributes["run_id"] == RUN, "back with its last event"
    assert ran == [RUN]

    client.async_get_run_feed.return_value = answer("7", loads=[load(name="Boiler")])
    await poll_again(hass, freezer)
    assert ran == [RUN]

    # And the next run is one more.
    client.async_get_run_feed.return_value = answer(
        "8", said(run_id=OTHER_RUN), loads=[load(name="Boiler")]
    )
    await poll_again(hass, freezer)
    assert ran == [RUN, OTHER_RUN]


async def test_the_readme_automation_runs_for_each_finished_run_and_for_nothing_else(
    hass: HomeAssistant, freezer
) -> None:
    third = "3e3e3e3e-0000-4000-8000-000000000005"
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    ran = await set_up_readme_automation(hass)

    # Three in one answer, as after Home Assistant has been off for some hours.
    client.async_get_run_feed.return_value = answer(
        "9", said(), said(run_id=OTHER_RUN), said(run_id=third)
    )
    await poll_again(hass, freezer)
    assert ran == [RUN, OTHER_RUN, third]

    client.async_get_run_feed.return_value = answer(
        "11", said("revised", run_id=third, energyKwh=2.6), said("withdrawn", run_id=third)
    )
    await poll_again(hass, freezer)
    assert hass.states.get(HEATER_ENTITY).attributes["event_type"] == "run_withdrawn"
    assert ran == [RUN, OTHER_RUN, third]


async def test_the_readme_automation_runs_for_the_first_run_of_a_load_just_named(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    ran = await set_up_readme_automation(hass, CHARGER_ENTITY)

    client.async_get_run_feed.return_value = answer(
        "7", said(load_id=CHARGER), loads=[load(), load(CHARGER, "Car charger")]
    )
    await poll_again(hass, freezer)

    assert ran == [RUN]


# ---- The loads -----------------------------------------------------------------


async def test_a_load_first_named_with_its_run_gets_its_entity_and_then_the_run(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    assert hass.states.get(CHARGER_ENTITY) is None

    client.async_get_run_feed.return_value = answer(
        "7", said(load_id=CHARGER), loads=[load(), load(CHARGER, "Car charger")]
    )
    await poll_again(hass, freezer)

    state = hass.states.get(CHARGER_ENTITY)
    assert state is not None
    assert state.attributes["event_type"] == "run_finished"
    assert state.attributes["run_id"] == RUN
    assert hass.states.get(HEATER_ENTITY).state == "unknown", "the other load fired nothing"


async def test_a_renamed_load_keeps_its_entity_and_a_deleted_one_loses_it(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer(
        "6", reset=True, loads=[load(), load(CHARGER, "Car charger")]
    )
    await set_up(hass, entry, client)
    registry = er.async_get(hass)
    unique_id = registry.async_get(HEATER_ENTITY).unique_id

    client.async_get_run_feed.return_value = answer("6", loads=[load(name="Boiler")])
    await poll_again(hass, freezer)

    assert registry.async_get(HEATER_ENTITY).unique_id == unique_id, "the id an automation points at stays"
    assert hass.states.get("event.boiler_run") is None
    assert hass.states.get(CHARGER_ENTITY) is None
    assert registry.async_get(CHARGER_ENTITY) is None

    # The name is the load's new one at the latest from the next reload.
    await reload(hass, entry, client)
    assert hass.states.get(HEATER_ENTITY).name == "Runs: Boiler"


async def test_what_is_said_of_a_load_that_is_not_named_is_fired_nowhere(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)

    client.async_get_run_feed.return_value = answer("7", said("withdrawn", load_id=CHARGER))
    await poll_again(hass, freezer)

    assert hass.states.get(HEATER_ENTITY).state == "unknown"
    assert hass.states.get(CHARGER_ENTITY) is None
    assert cursors(client)[-1] == "6"
    await poll_again(hass, freezer)
    assert cursors(client)[-1] == "7", "and it is not asked for again"


async def test_an_account_without_loads_has_no_event_entities(hass: HomeAssistant) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("0", reset=True, loads=[])

    await set_up(hass, entry, client)

    assert hass.states.async_entity_ids("event") == []


# ---- The poll ------------------------------------------------------------------


async def test_a_read_that_never_answers_holds_up_neither_setup_nor_the_readings(
    hass: HomeAssistant,
) -> None:
    hass.states.async_set(POWER, "100")
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_write.return_value = WriteResult(WriteOutcome.OK)
    never = asyncio.Event()

    async def _hangs(cursor):
        await never.wait()

    client.async_get_run_feed.side_effect = _hangs

    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        # Not async_block_till_done: that would wait for the read this is about.
        await asyncio.sleep(0)
    assert entry.state is ConfigEntryState.LOADED
    client.async_get_run_feed.assert_awaited()

    hass.states.async_set(POWER, "250")
    await asyncio.sleep(0)
    await entry.runtime_data.forwarder.async_flush()
    client.async_write.assert_awaited()
    assert "250" in client.async_write.await_args.args[0]

    never.set()
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_failures_make_it_ask_less_often_up_to_the_hour_and_an_answer_resets_it(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    assert client.async_get_run_feed.await_count == 1

    client.async_get_run_feed.side_effect = TagHistorianConnectionError("no answer")
    await poll_again(hass, freezer)
    assert client.async_get_run_feed.await_count == 2
    assert hass.states.get(HEATER_ENTITY).state == "unknown", "a failed read leaves the entity as it was"

    # Ten minutes now, not five.
    await poll_again(hass, freezer)
    assert client.async_get_run_feed.await_count == 2
    await poll_again(hass, freezer)
    assert client.async_get_run_feed.await_count == 3

    # A key Tag Historian rejects is one more failure here; reauthentication is the quota poll's.
    client.async_get_run_feed.side_effect = TagHistorianAuthError("rejected")
    await poll_again(hass, freezer, 1200)
    assert client.async_get_run_feed.await_count == 4
    await poll_again(hass, freezer, 2400)
    assert client.async_get_run_feed.await_count == 5
    await poll_again(hass, freezer, 3000)
    assert client.async_get_run_feed.await_count == 5, "never sooner than the hour allows"
    await poll_again(hass, freezer, 600)
    assert client.async_get_run_feed.await_count == 6
    assert entry.state is ConfigEntryState.LOADED

    client.async_get_run_feed.side_effect = None
    await poll_again(hass, freezer, RUNS_SLOWEST_POLL_SECONDS)
    assert client.async_get_run_feed.await_count == 7
    assert hass.states.get(HEATER_ENTITY).state == "unknown"
    await poll_again(hass, freezer)
    assert client.async_get_run_feed.await_count == 8, "back to every five minutes"
    assert cursors(client) == [None] + ["6"] * 7


async def test_it_never_asks_sooner_than_five_minutes_whatever_the_answer_says(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True, poll=5)
    await set_up(hass, entry, client)

    await poll_again(hass, freezer, 150)
    assert client.async_get_run_feed.await_count == 1
    await poll_again(hass, freezer, 150)
    assert client.async_get_run_feed.await_count == 2

    # An answer that asks for longer is given longer, up to the hour.
    client.async_get_run_feed.return_value = answer("6", poll=86400)
    await poll_again(hass, freezer)
    assert client.async_get_run_feed.await_count == 3
    await poll_again(hass, freezer, 3000)
    assert client.async_get_run_feed.await_count == 3
    await poll_again(hass, freezer, 600)
    assert client.async_get_run_feed.await_count == 4


async def test_an_answer_that_says_there_is_more_is_followed_at_once_a_few_times_at_most(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    events = fired(hass, HEATER_ENTITY)

    client.async_get_run_feed.side_effect = [
        answer("7", said(), more=True),
        answer("8", said("revised"), more=False),
    ]
    await poll_again(hass, freezer)
    assert cursors(client) == [None, "6", "7"]
    assert [state.attributes["event_type"] for state in events] == ["run_finished", "run_revised"]

    client.async_get_run_feed.reset_mock()
    client.async_get_run_feed.side_effect = None
    client.async_get_run_feed.return_value = answer("8", more=True)
    await poll_again(hass, freezer)
    assert client.async_get_run_feed.await_count == RUNS_MOST_PAGES, "the rest waits for the next poll"


async def test_a_tag_historian_without_the_feed_is_asked_once_an_hour_and_fires_nothing(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = None

    await set_up(hass, entry, client)

    assert hass.states.async_entity_ids("event") == []
    await poll_again(hass, freezer, 3000)
    assert client.async_get_run_feed.await_count == 1
    await poll_again(hass, freezer, 600)
    assert client.async_get_run_feed.await_count == 2


async def test_a_feed_that_goes_away_leaves_the_entities_as_they_were(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)

    client.async_get_run_feed.return_value = None
    await poll_again(hass, freezer)

    assert er.async_get(hass).async_get(HEATER_ENTITY) is not None, "not named is not the same as gone"
    assert hass.states.get(HEATER_ENTITY).state == "unknown"


# ---- An entry of the answer -----------------------------------------------------


@pytest.mark.parametrize(
    "changes",
    [
        {"kind": "started"},
        {"kind": None},
        {"runId": ""},
        {"runId": 7},
        {"loadId": None},
        {"startAt": "yesterday"},
        {"endAt": None},
        {"startAt": "2026-12-13T09:30:00Z", "endAt": "2026-12-13T08:30:00Z"},
    ],
)
def test_an_entry_without_what_every_event_has_is_left_out(changes: dict) -> None:
    assert parse_event(said(**changes)) is None


def test_an_entry_that_is_not_an_object_is_left_out() -> None:
    assert parse_event("finished") is None
    assert parse_event(None) is None
    assert parse_load(None) is None
    assert parse_load({"loadId": HEATER, "name": "  "}) is None
    assert parse_load({"name": "Water heater"}) is None


def test_an_entry_is_read_as_it_was_answered_and_what_is_not_known_is_left_out() -> None:
    event = parse_event(said())
    assert event.event_type == "run_finished"
    assert event.load_id == HEATER
    assert event.duration == 3600.0
    assert event.energy_kwh == 2.4

    # A series that is not in W, kW or MW has no energy in kWh; a word for the
    # end this version does not know is not passed on as if it were known.
    other = parse_event(
        said(energyKwh=None, end="guessed", endClear="yes", durationSeconds=None, runId=RUN.upper())
    )
    assert other.energy_kwh is None
    assert other.end_kind is None
    assert other.end_clear is None
    assert other.duration == 3600.0, "from its start and end"
    assert other.run_id == RUN
    assert "energy_kwh" not in other.attributes()
    assert "end_kind" not in other.attributes()
    assert parse_event(said(energyKwh=True)).energy_kwh is None, "true is not a measurement"


async def test_one_unreadable_entry_does_not_take_the_others_with_it(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass)
    client = make_client()
    client.async_get_run_feed.return_value = answer("6", reset=True)
    await set_up(hass, entry, client)
    events = fired(hass, HEATER_ENTITY)

    client.async_get_run_feed.return_value = answer(
        "9", said(endAt=None), "nonsense", said(run_id=OTHER_RUN)
    )
    await poll_again(hass, freezer)

    assert [state.attributes["run_id"] for state in events] == [OTHER_RUN]


def test_the_event_types_are_the_ones_every_language_names() -> None:
    import json
    from pathlib import Path

    translations = Path(__file__).parent.parent / "custom_components" / DOMAIN / "translations"
    for path in sorted(translations.glob("*.json")):
        words = json.loads(path.read_text(encoding="utf-8"))["entity"]["event"]["load_run"]
        assert "{name}" in words["name"], path.name
        assert set(words["state_attributes"]["event_type"]["state"]) == set(EVENT_TYPES.values()), path.name
        assert set(words["state_attributes"]["end_kind"]["state"]) == {"step", "ramp", "floor", "set"}, path.name


# ---- The request ---------------------------------------------------------------------


@pytest.fixture
def client(hass: HomeAssistant, aioclient_mock) -> TagHistorianClient:
    return TagHistorianClient(
        async_get_clientsession(hass), "api.taghistorian.com", "not-a-real-key"
    )


async def test_the_first_request_has_no_cursor_and_the_key_the_readings_are_sent_with(
    client, aioclient_mock
) -> None:
    aioclient_mock.get(f"{FEED_URL}?limit=200", json=answer("6", reset=True))

    got = await client.async_get_run_feed(None)

    assert got["cursor"] == "6"
    method, url, _, headers = aioclient_mock.mock_calls[0]
    assert method == "GET"
    assert url.path == "/api/loads/runs/feed"
    assert "cursor" not in url.query
    assert headers["Authorization"] == "Token not-a-real-key"


async def test_a_later_request_sends_the_cursor_it_was_given(client, aioclient_mock) -> None:
    aioclient_mock.get(f"{FEED_URL}?limit=200&cursor=6", json=answer("7", said()))

    got = await client.async_get_run_feed("6")

    assert got["events"][0]["runId"] == RUN
    assert aioclient_mock.mock_calls[0][1].query["cursor"] == "6"


async def test_a_404_is_a_tag_historian_without_the_feed(client, aioclient_mock) -> None:
    aioclient_mock.get(f"{FEED_URL}?limit=200", status=404)

    assert await client.async_get_run_feed(None) is None


@pytest.mark.parametrize("status", [429, 500, 502, 503])
async def test_any_other_refusal_is_a_read_that_failed(client, aioclient_mock, status) -> None:
    aioclient_mock.get(f"{FEED_URL}?limit=200", status=status)

    with pytest.raises(TagHistorianConnectionError):
        await client.async_get_run_feed(None)


async def test_a_rejected_key_is_said_to_be_one(client, aioclient_mock) -> None:
    aioclient_mock.get(f"{FEED_URL}?limit=200", status=401)

    with pytest.raises(TagHistorianAuthError):
        await client.async_get_run_feed(None)


@pytest.mark.parametrize(
    "body",
    [
        [],
        {"error": "x"},
        {"cursor": "6", "loads": [], "events": None},
        {"cursor": "", "loads": [], "events": []},
        {"cursor": 6, "loads": [], "events": []},
        {"cursor": "6", "events": []},
    ],
)
async def test_an_answer_that_is_not_the_feed_is_a_read_that_failed(
    client, aioclient_mock, body
) -> None:
    aioclient_mock.get(f"{FEED_URL}?limit=200", json=body)

    with pytest.raises(TagHistorianConnectionError):
        await client.async_get_run_feed(None)


async def test_a_page_in_place_of_json_is_a_read_that_failed(client, aioclient_mock) -> None:
    aioclient_mock.get(f"{FEED_URL}?limit=200", text="<html>Sign in</html>")

    with pytest.raises(TagHistorianConnectionError):
        await client.async_get_run_feed(None)
