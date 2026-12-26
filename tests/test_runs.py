"""The event entities of finished runs: each run fired once, and nothing else.

Every run here is an entry of ``GET /api/runs/finished`` as the API gives it.
The API keeps nothing of what was said, so the tests are about what the
integration keeps: a run fired once across polls, reloads and restarts; one
that is found otherwise, or not at all, said to be; nothing from before; and a
poll that never holds up the readings.
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.const import __version__ as HA_VERSION
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.setup import async_setup_component
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian.api import (
    FinishedRunsAnswer,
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
    FINISHED,
    FIRED_WITHIN,
    REVISED,
    RUNS_IDLE_POLL_SECONDS,
    RUNS_POLL_SECONDS,
    RUNS_SLOWEST_POLL_SECONDS,
    WITHDRAWN,
    Run,
    Source,
    compare,
    parse_run,
    parse_source,
)

from .conftest import make_client, readme_automation

CLIENT_PATH = "custom_components.tag_historian.TagHistorianClient"
RUNS_URL = "https://api.taghistorian.com/api/runs/finished"

POWER = "sensor.house_power"
HEATER = "0a0a0a0a-0000-4000-8000-000000000001"
WASHER = "0b0b0b0b-0000-4000-8000-000000000002"
RUN = "1c1c1c1c-0000-4000-8000-000000000003"
OTHER_RUN = "2d2d2d2d-0000-4000-8000-000000000004"
THIRD_RUN = "3e3e3e3e-0000-4000-8000-000000000005"

HEATER_ENTITY = "event.water_heater_run"
WASHER_ENTITY = "event.washing_machine_power_run"

NOW = datetime(2026, 12, 13, 10, 12, tzinfo=UTC)


@pytest.fixture(autouse=True)
def at_ten_twelve(freezer):
    """Runs are judged against the clock: it stands at 10:12, and moves when an event is waited on."""
    freezer.move_to(NOW)

    async def _moves_on() -> None:
        freezer.tick(timedelta(milliseconds=2))

    with patch("custom_components.tag_historian.runs._next_moment", _moves_on):
        yield


def heater(name: str = "Water heater", complete_to: str | None = "2026-12-13T09:55:00Z") -> dict:
    return {
        "id": HEATER,
        "kind": "load",
        "name": name,
        "tagName": POWER,
        "completeTo": complete_to,
    }


def washer(name: str = "Washing machine power") -> dict:
    return {
        "id": WASHER,
        "kind": "machine",
        "name": name,
        "tagName": "sensor.washing_machine_power",
        "completeTo": "2026-12-13T09:55:00Z",
    }


def ran(run_id: str = RUN, source_id: str = HEATER, **changes) -> dict:
    """One run as the API answers it: an hour that used 2.4 kWh."""
    run = {
        "id": run_id,
        "sourceId": source_id,
        "startAt": "2026-12-13T08:30:00Z",
        "endAt": "2026-12-13T09:30:00Z",
        "durationSeconds": 3600.0,
        "energyKwh": 2.4,
        "endClear": True,
    }
    run.update(changes)
    return run


def second(**changes) -> dict:
    return ran(
        OTHER_RUN, startAt="2026-12-13T09:35:00Z", endAt="2026-12-13T09:45:00Z", **changes
    )


def third(**changes) -> dict:
    return ran(
        THIRD_RUN, startAt="2026-12-13T09:50:00Z", endAt="2026-12-13T10:00:00Z", **changes
    )


def answer(
    *runs, sources: list[dict] | None = None, poll: int = 300, etag: str | None = None
) -> FinishedRunsAnswer:
    return FinishedRunsAnswer(
        {
            "pollSeconds": poll,
            "from": "2026-12-11T10:00:00Z",
            "sources": [heater()] if sources is None else sources,
            "runs": list(runs),
        },
        etag,
    )


def make_entry(hass: HomeAssistant, entities: list[str] | None = None) -> MockConfigEntry:
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "api.taghistorian.com", CONF_API_KEY: "not-a-real-key"},
        options={CONF_ENTITIES: entities or [], CONF_MIN_INTERVAL: 10},
        unique_id="11111111-2222-3333-4444-555555555555",
    )
    entry.add_to_hass(hass)
    return entry


# Set up here unless a test says otherwise: before every run of the answers.
SET_UP_AT = datetime(2026, 12, 13, 8, 0, tzinfo=UTC)


async def set_up(
    hass: HomeAssistant, first: FinishedRunsAnswer | None, at: datetime = SET_UP_AT
):
    """An entry whose first answer is ``first``, given at ``at``."""
    entry = make_entry(hass)
    client = make_client()
    client.async_get_finished_runs.return_value = first
    with (
        patch(CLIENT_PATH, return_value=client),
        patch("custom_components.tag_historian.runs.dt_util.utcnow", return_value=at),
    ):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.LOADED
    return entry, client


async def reload(hass: HomeAssistant, entry: MockConfigEntry, client) -> None:
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.LOADED


async def poll(hass: HomeAssistant, freezer, client, given=None, seconds=RUNS_POLL_SECONDS) -> None:
    """Let ``seconds`` pass, with ``given`` as what the API answers from now on."""
    if given is not None:
        client.async_get_finished_runs.return_value = given
    freezer.tick(timedelta(seconds=seconds))
    async_fire_time_changed(hass)
    await hass.async_block_till_done()


def fired(hass: HomeAssistant, entity_id: str = HEATER_ENTITY) -> list:
    """What the entity fires from here on, as the state it left. Coming back is no event."""
    seen: list = []

    @callback
    def _changed(event) -> None:
        old, new = event.data.get("old_state"), event.data.get("new_state")
        if (
            event.data.get("entity_id") == entity_id
            and old is not None
            and old.state not in ("unavailable", new.state if new else None)
            and new is not None
            and "run_id" in new.attributes
        ):
            seen.append(new)

    hass.bus.async_listen("state_changed", _changed)
    return seen


def types(events: list) -> list[str]:
    return [state.attributes["event_type"] for state in events]


# ---- What an answer adds to the one before -----------------------------------------


def _run(run_id: str, start: float, end: float, **changes) -> Run:
    """A run of the heater, its edges in hours before NOW."""
    values = {"energy_kwh": 2.0, "end_clear": True, **changes}
    return Run(run_id, HEATER, NOW - timedelta(hours=start), NOW - timedelta(hours=end), **values)


def _compare(known, listed, *, complete_to: float | None = 0.25, since: float = 24):
    """An answer against what was known, of a heater first named ``since`` hours before NOW."""
    source = Source(
        HEATER,
        "load",
        "Water heater",
        POWER,
        None if complete_to is None else NOW - timedelta(hours=complete_to),
        since=NOW - timedelta(hours=since),
    )
    keep, events = compare(
        known, {HEATER: source}, listed, NOW - timedelta(hours=48), NOW
    )
    return keep, [(event.event_type, event.run.run_id, event.replaces) for event in events]


def test_a_new_run_is_finished_once() -> None:
    keep, events = _compare([], [_run("a", 2, 1)])
    assert events == [(FINISHED, "a", None)]
    assert _compare(keep.values(), [_run("a", 2, 1)])[1] == []


def test_what_a_source_did_before_it_was_first_seen_is_not_news_then_or_later() -> None:
    keep, events = _compare([], [_run("a", 2, 1)], since=0)
    assert events == []
    assert _compare(keep.values(), [_run("a", 2, 0.5)])[1] == [], "nor when it is found otherwise"
    assert _compare(keep.values(), [])[1] == [], "nor when it is gone"


def test_a_run_from_before_the_source_was_first_seen_is_not_news_when_it_is_first_listed_later() -> None:
    keep, events = _compare([], [_run("a", 2, 1), _run("b", 0.9, 0.2)], since=0.5)
    assert events == [(FINISHED, "b", None)]
    assert not keep["a"].fired


def test_a_run_first_seen_half_a_day_late_is_not_fired() -> None:
    hours = FIRED_WITHIN.total_seconds() / 3600
    assert _compare([], [_run("a", hours + 1, hours + 0.01)])[1] == []
    assert _compare([], [_run("a", hours + 1, hours - 0.01)])[1] == [(FINISHED, "a", None)]


def test_a_fired_run_found_otherwise_is_revised_and_small_changes_are_not_said() -> None:
    known = [_run("a", 2, 1, fired=True)]
    assert _compare(known, [_run("a", 2, 0.5)])[1] == [(REVISED, "a", None)]
    assert _compare(known, [_run("a", 2, 1, energy_kwh=2.2)])[1] == [(REVISED, "a", None)]
    keep, events = _compare(known, [_run("a", 2, 1, energy_kwh=2.015)])
    assert events == []
    assert keep["a"].energy_kwh == 2.0, "compared with what was fired, so small steps add up"
    assert _compare(known, [_run("a", 2, 1, energy_kwh=None)])[1] == []


def test_a_run_found_at_another_start_replaces_the_one_that_was_fired() -> None:
    known = [_run("a", 2, 1, fired=True)]
    keep, events = _compare(known, [_run("b", 1.9, 1)])
    assert events == [(REVISED, "b", "a")]
    assert set(keep) == {"b"}
    assert _compare(known, [_run("b", 1.9, 1)], complete_to=None)[1] == [(REVISED, "b", "a")]
    # A later run is another run.
    assert (FINISHED, "c", None) in _compare(known, [_run("c", 0.9, 0.5)])[1]


def test_a_fired_run_found_to_be_two_is_never_finished_again() -> None:
    known = [_run("a", 2, 0.5, fired=True)]
    keep, events = _compare(known, [_run("a", 2, 1.5), _run("b", 1.3, 0.5)])
    assert events == [(REVISED, "a", None), (REVISED, "b", "a")]
    assert _compare(keep.values(), [_run("a", 2, 1.5), _run("b", 1.3, 0.5)])[1] == []
    # Both under new ids.
    assert _compare(known, [_run("c", 1.9, 1.5), _run("b", 1.3, 0.5)])[1] == [(REVISED, "c", "a"), (REVISED, "b", "a")]
    # Of one that was not news, neither part is.
    assert _compare([_run("a", 2, 0.5)], [_run("a", 2, 1.5), _run("b", 1.3, 0.5)])[1] == []


def test_what_is_left_of_a_run_from_before_the_answer_begins_is_not_another_run() -> None:
    known = [_run("a", 49, 47.5, fired=True)]
    keep, events = _compare(known, [_run("b", 47.9, 47.5)])
    assert events == []
    assert set(keep) == {"a"}


def test_the_same_run_under_another_id_is_not_said() -> None:
    known = [_run("a", 2, 1, fired=True)]
    keep, events = _compare(known, [_run("b", 2, 1)])
    assert events == []
    assert keep["b"].fired


def test_a_run_that_is_gone_is_withdrawn_once_and_only_where_the_answer_is_complete() -> None:
    known = [_run("a", 2, 1, fired=True)]
    keep, events = _compare(known, [])
    assert events == [(WITHDRAWN, "a", None)]
    assert _compare(keep.values(), [])[1] == []
    assert _compare(keep.values(), [_run("a", 2, 1)])[1] == [(REVISED, "a", None)], "and back is no new run"

    # Tag Historian is going through the readings again, or has not come to its end yet.
    for complete_to in (None, 1.0, 5.0):
        keep, events = _compare(known, [], complete_to=complete_to)
        assert events == []
        assert keep["a"].fired
    # Older than the answer goes back: forgotten, not withdrawn.
    assert _compare([_run("a", 50, 49, fired=True)], []) == ({}, [])
    assert _compare([_run("a", 50, 40, fired=True)], [])[1] == []


# ---- The entity --------------------------------------------------------------------


async def test_a_load_and_a_machine_have_an_event_entity_and_a_finished_run_is_fired_on_it(
    hass: HomeAssistant, freezer
) -> None:
    both = [heater(), washer()]
    earlier = ran(OTHER_RUN, startAt="2026-12-13T07:00:00Z", endAt="2026-12-13T07:45:00Z")
    entry, client = await set_up(hass, answer(earlier, sources=both))

    state = hass.states.get(HEATER_ENTITY)
    assert state.state == "unknown", "nothing from before the integration asked is fired"
    assert state.name == "Runs: Water heater"
    assert state.attributes["event_types"] == ["run_finished", "run_revised", "run_withdrawn"]
    assert hass.states.get(WASHER_ENTITY).name == "Runs: Washing machine power"
    registered = er.async_get(hass).async_get(HEATER_ENTITY)
    assert registered.unique_id == f"{entry.entry_id}_run_{HEATER}"

    await poll(hass, freezer, client, answer(earlier, ran(source_id=WASHER), sources=both))

    attributes = hass.states.get(WASHER_ENTITY).attributes
    assert attributes["event_type"] == "run_finished"
    assert attributes["run_id"] == RUN
    assert attributes["start"] == "2026-12-13T08:30:00+00:00"
    assert attributes["end"] == "2026-12-13T09:30:00+00:00"
    assert attributes["duration"] == 3600
    assert attributes["energy_kwh"] == 2.4
    assert attributes["end_clear"] is True
    assert "replaces" not in attributes
    assert hass.states.get(HEATER_ENTITY).state == "unknown"


@pytest.mark.parametrize("first", [None, "2026-12-13T09:55:00Z"], ids=["being gone through", "complete"])
async def test_a_run_from_before_setup_that_a_later_answer_is_the_first_to_list_is_not_fired(
    hass: HomeAssistant, freezer, first
) -> None:
    # The hourly pass had not stored it, or the readings were being gone through.
    entry, client = await set_up(hass, answer(sources=[heater(complete_to=first)]), at=NOW)
    events = fired(hass)

    await poll(hass, freezer, client, answer(ran()))
    await reload(hass, entry, client)
    assert events == []

    # One that ended after setup is, also when Home Assistant was away in between.
    after = ran(OTHER_RUN, startAt="2026-12-13T10:13:00Z", endAt="2026-12-13T10:16:00Z")
    client.async_get_finished_runs.return_value = answer(ran(), after)
    freezer.tick(timedelta(seconds=30))
    await reload(hass, entry, client)
    assert [state.attributes["run_id"] for state in events] == [OTHER_RUN]


async def test_a_run_is_fired_once_and_later_as_what_it_became(hass: HomeAssistant, freezer) -> None:
    _, client = await set_up(hass, answer())
    events = fired(hass)

    await poll(hass, freezer, client, answer(ran()))
    await poll(hass, freezer, client)
    await poll(hass, freezer, client, answer(ran(energyKwh=2.6)))
    await poll(hass, freezer, client, answer())
    await poll(hass, freezer, client)

    assert types(events) == [FINISHED, REVISED, WITHDRAWN]
    assert events[1].attributes["energy_kwh"] == 2.6
    assert events[2].attributes["run_id"] == RUN


async def test_after_a_reload_nothing_is_fired_again_and_what_finished_meanwhile_is(
    hass: HomeAssistant, freezer
) -> None:
    entry, client = await set_up(hass, answer())
    await poll(hass, freezer, client, answer(ran()))
    last_fired = hass.states.get(HEATER_ENTITY).state
    events = fired(hass)

    await reload(hass, entry, client)
    assert events == []
    assert hass.states.get(HEATER_ENTITY).state == last_fired, "back with the event it last fired"

    client.async_get_finished_runs.return_value = answer(ran(), second())
    freezer.tick(timedelta(seconds=30))
    await reload(hass, entry, client)
    assert [state.attributes["run_id"] for state in events] == [OTHER_RUN]


async def test_after_a_restart_the_entities_are_back_before_the_api_answers(
    hass: HomeAssistant, hass_storage
) -> None:
    entry = make_entry(hass)
    key = STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)
    hass_storage[key] = {
        "version": 1,
        "minor_version": 1,
        "key": key,
        "data": {"sources": [heater(), washer()], "runs": []},
    }
    client = make_client()
    never = asyncio.Event()

    async def _hangs(etag):
        await never.wait()

    client.async_get_finished_runs.side_effect = _hangs
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await asyncio.sleep(0)

    assert hass.states.get(HEATER_ENTITY) is not None
    assert hass.states.get(WASHER_ENTITY) is not None

    never.set()
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_it_is_saved_before_it_is_fired_and_a_save_that_fails_fires_nothing_yet(
    hass: HomeAssistant, hass_storage, freezer
) -> None:
    entry, client = await set_up(hass, answer(etag='W/"one"'))
    key = STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)
    events = fired(hass)
    saved_when_fired: list[bool] = []
    hass.bus.async_listen(
        "state_changed",
        callback(lambda _: saved_when_fired.append(hass_storage[key]["data"]["runs"][0]["fired"])),
    )

    with patch(
        "custom_components.tag_historian.runs.Store.async_save", side_effect=OSError("disk full")
    ):
        await poll(hass, freezer, client, answer(ran(), etag='W/"two"'))
    assert events == []

    await poll(hass, freezer, client, seconds=RUNS_SLOWEST_POLL_SECONDS)
    assert client.async_get_finished_runs.await_args.args == ('W/"one"',), "what was not kept was not taken"
    assert types(events) == [FINISHED]
    assert saved_when_fired == [True]


async def test_removing_the_entry_forgets_the_runs(hass: HomeAssistant, hass_storage) -> None:
    entry, client = await set_up(hass, answer(ran()))
    key = STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)
    assert key in hass_storage

    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_remove(entry.entry_id)
        await hass.async_block_till_done()

    assert key not in hass_storage


async def test_a_renamed_load_keeps_its_entity_and_a_deleted_one_loses_it(
    hass: HomeAssistant, freezer
) -> None:
    entry, client = await set_up(hass, answer(sources=[heater(), washer()]))
    registry = er.async_get(hass)
    unique_id = registry.async_get(HEATER_ENTITY).unique_id

    await poll(hass, freezer, client, answer(sources=[heater("Boiler")]))

    assert registry.async_get(HEATER_ENTITY).unique_id == unique_id, "what an automation points at stays"
    assert hass.states.get("event.boiler_run") is None
    assert registry.async_get(WASHER_ENTITY) is None
    await reload(hass, entry, client)
    assert hass.states.get(HEATER_ENTITY).name == "Runs: Boiler"


LAUNDRY = "0c0c0c0c-0000-4000-8000-000000000006"


def laundry() -> dict:
    """The washer after its power series got another name: another id, and the one it had."""
    return {
        **washer("Laundry power"),
        "id": LAUNDRY,
        "tagName": "sensor.laundry_power",
        "formerIds": [WASHER.upper()],
    }


@pytest.mark.parametrize("stopped_in_between", [False, True])
async def test_a_machine_whose_series_is_renamed_keeps_its_entity_and_its_automation(
    hass: HomeAssistant, freezer, hass_storage, stopped_in_between: bool
) -> None:
    told = await readme_automation(hass, README_SECTION)
    entry, client = await set_up(hass, answer(sources=[washer()]))
    await poll(hass, freezer, client, answer(ran(source_id=WASHER), sources=[washer()]))
    assert len(told) == 1
    registry = er.async_get(hass)

    # The same run, under the ids the new name gives.
    same = ran(THIRD_RUN, source_id=LAUNDRY)
    if stopped_in_between:
        # The answer was saved, and Home Assistant stopped before the registry was changed.
        assert await hass.config_entries.async_unload(entry.entry_id)
        saved = hass_storage[STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)]["data"]
        saved["sources"] = [{**laundry(), "since": saved["sources"][0]["since"]}]
        saved["runs"] = [{**same, "fired": True}]
        client.async_get_finished_runs.return_value = answer(same, sources=[laundry()])
        with patch(CLIENT_PATH, return_value=client):
            assert await hass.config_entries.async_setup(entry.entry_id)
            await hass.async_block_till_done()
    else:
        await poll(hass, freezer, client, answer(same, sources=[laundry()]))

    assert registry.async_get(WASHER_ENTITY).unique_id.endswith(LAUNDRY)
    assert registry.async_get("event.laundry_power_run") is None
    assert hass.states.get(WASHER_ENTITY).state != "unavailable"
    assert len(told) == 1

    done = second(source_id=LAUNDRY)
    await poll(hass, freezer, client, answer(same, done, sources=[laundry()]))
    assert len(told) == 2
    await reload(hass, entry, client)
    assert hass.states.get(WASHER_ENTITY).name == "Runs: Laundry power"
    assert len(told) == 2


async def test_the_readme_automation_tells_once_of_a_run_later_found_to_be_two(
    hass: HomeAssistant, freezer
) -> None:
    told = await readme_automation(hass, README_SECTION)
    _, client = await set_up(hass, answer(sources=[washer()]))
    whole = ran(source_id=WASHER, endAt="2026-12-13T09:41:00Z")
    await poll(hass, freezer, client, answer(whole, sources=[washer()]))
    parts = (
        ran(source_id=WASHER, endAt="2026-12-13T09:00:00Z"),
        ran(OTHER_RUN, source_id=WASHER, startAt="2026-12-13T09:10:00Z", endAt="2026-12-13T09:41:00Z"),
    )
    await poll(hass, freezer, client, answer(*parts, sources=[washer()]))
    assert len(told) == 1


async def test_a_load_first_named_with_its_runs_gets_its_entity_and_fires_only_the_next(
    hass: HomeAssistant, freezer
) -> None:
    """Defining a load has months of readings gone through: none of that is news."""
    _, client = await set_up(hass, answer(sources=[]))
    events = fired(hass)
    await poll(hass, freezer, client, answer(ran()), RUNS_IDLE_POLL_SECONDS)
    assert hass.states.get(HEATER_ENTITY).state == "unknown"

    after = ran(OTHER_RUN, startAt="2026-12-13T10:43:00Z", endAt="2026-12-13T10:46:00Z")
    await poll(hass, freezer, client, answer(ran(), second(id=THIRD_RUN), after))
    assert [state.attributes["run_id"] for state in events] == [OTHER_RUN]


# ---- The README's automation ---------------------------------------------------------

README_SECTION = "## Tell me when the washing machine is done"


async def test_the_readme_automation_tells_once_through_failed_reads_reloads_and_revisions(
    hass: HomeAssistant, freezer
) -> None:
    entry, client = await set_up(hass, answer(sources=[washer()]))
    told = await readme_automation(hass, README_SECTION)
    done = ran(source_id=WASHER, energyKwh=0.8349, endAt="2026-12-13T09:41:00Z")

    await poll(hass, freezer, client, answer(done, sources=[washer()]))
    once = [
        {
            "title": "The washing machine is done",
            "message": "It ran for 71 min and used 0.83 kWh.",
        }
    ]
    assert told == once

    client.async_get_finished_runs.side_effect = TagHistorianConnectionError("no answer")
    await poll(hass, freezer, client)
    client.async_get_finished_runs.side_effect = None
    await poll(hass, freezer, client, seconds=2 * RUNS_POLL_SECONDS)
    await reload(hass, entry, client)
    await poll(hass, freezer, client, answer(done, sources=[washer("Washer")]))
    await poll(hass, freezer, client, answer({**done, "energyKwh": 1.2}, sources=[washer("Washer")]))
    await poll(hass, freezer, client, answer(sources=[washer("Washer")]))
    assert hass.states.get(WASHER_ENTITY).attributes["event_type"] == WITHDRAWN
    assert told == once

    # Without its energy the sentence is still one.
    unknown = third(sourceId=WASHER, energyKwh=None)
    await poll(hass, freezer, client, answer(unknown, sources=[washer("Washer")]))
    assert [t["message"] for t in told[1:]] == ["It ran for 10 min."]


async def test_the_readme_automation_tells_of_each_of_several_runs_in_one_answer(
    hass: HomeAssistant, freezer
) -> None:
    _, client = await set_up(hass, answer(sources=[washer()]))
    told = await readme_automation(hass, README_SECTION)
    three = [{**run, "sourceId": WASHER} for run in (ran(), second(), third())]

    await poll(hass, freezer, client, answer(*three, sources=[washer()]))

    assert [t["message"][:14] for t in told] == ["It ran for 60 ", "It ran for 10 ", "It ran for 10 "]


@pytest.mark.skipif(
    tuple(int(part) for part in HA_VERSION.split(".")[:2]) < (2026, 10),
    reason="the oldest Home Assistant this is tested on has no Event received trigger",
)
async def test_the_event_received_trigger_the_readme_names_does_the_same(
    hass: HomeAssistant, freezer
) -> None:
    entry, client = await set_up(hass, answer(sources=[washer()]))
    told: list = []

    async def _tell(call) -> None:
        told.append(call.data["run"])

    hass.services.async_register("test", "tell", _tell)
    with patch("homeassistant.components.blueprint.models.DomainBlueprints.async_populate"):
        assert await async_setup_component(
            hass,
            "automation",
            {
                "automation": [
                    {
                        "alias": "Event received",
                        "triggers": [
                            {
                                "trigger": "event.received",
                                "target": {"entity_id": WASHER_ENTITY},
                                "options": {"event_type": ["run_finished"]},
                            }
                        ],
                        "actions": [
                            {
                                "action": "test.tell",
                                "data": {
                                    "run": f"{{{{ state_attr('{WASHER_ENTITY}', 'run_id') }}}}"
                                },
                            }
                        ],
                    }
                ]
            },
        )
        await hass.async_block_till_done()
    assert hass.states.get("automation.event_received").state == "on"

    done = ran(source_id=WASHER)
    await poll(hass, freezer, client, answer(done, sources=[washer()]))
    await reload(hass, entry, client)
    await poll(hass, freezer, client, answer({**done, "energyKwh": 3}, sources=[washer()]))

    assert told == [RUN]


# ---- The poll ------------------------------------------------------------------------


async def test_a_read_that_never_answers_holds_up_neither_setup_nor_the_readings(
    hass: HomeAssistant,
) -> None:
    # A minute ago: the next one is not inside the minimum interval of it.
    hass.states.async_set(POWER, "100", timestamp=dt_util.utcnow().timestamp() - 60)
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_write.return_value = WriteResult(WriteOutcome.OK)
    never = asyncio.Event()

    async def _hangs(etag):
        await never.wait()

    client.async_get_finished_runs.side_effect = _hangs
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        # Not async_block_till_done: that would wait for the read this is about.
        await asyncio.sleep(0)
    assert entry.state is ConfigEntryState.LOADED
    client.async_get_finished_runs.assert_awaited()

    hass.states.async_set(POWER, "250")
    await asyncio.sleep(0)
    await entry.runtime_data.forwarder.async_flush()
    client.async_write.assert_awaited()
    assert "250" in client.async_write.await_args.args[0]

    never.set()
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_an_answer_without_a_body_changes_nothing_and_the_tag_is_sent_back(
    hass: HomeAssistant, freezer
) -> None:
    _, client = await set_up(hass, answer(etag='W/"one"'))
    events = fired(hass)
    unchanged = FinishedRunsAnswer(None, 'W/"one"')

    await poll(hass, freezer, client, unchanged)
    await poll(hass, freezer, client, unchanged)
    await poll(hass, freezer, client, answer(ran(), etag='W/"two"'))
    await poll(hass, freezer, client)

    sent = [call.args[0] for call in client.async_get_finished_runs.await_args_list]
    assert sent == [None, 'W/"one"', 'W/"one"', 'W/"one"', 'W/"two"']
    assert types(events) == [FINISHED]


async def test_failures_make_it_ask_less_often_up_to_the_hour_and_an_answer_resets_it(
    hass: HomeAssistant, freezer
) -> None:
    entry, client = await set_up(hass, answer())
    asked = client.async_get_finished_runs

    asked.side_effect = TagHistorianConnectionError("no answer")
    await poll(hass, freezer, client)
    assert asked.await_count == 2
    assert hass.states.get(HEATER_ENTITY).state == "unknown", "a failed read leaves it as it was"
    # Ten minutes now, not five.
    await poll(hass, freezer, client)
    assert asked.await_count == 2
    await poll(hass, freezer, client)
    assert asked.await_count == 3

    # A key Tag Historian rejects is one more failure here; reauthentication is the quota poll's.
    asked.side_effect = TagHistorianAuthError("rejected")
    await poll(hass, freezer, client, seconds=1200)
    await poll(hass, freezer, client, seconds=2400)
    assert asked.await_count == 5
    await poll(hass, freezer, client, seconds=3000)
    assert asked.await_count == 5
    await poll(hass, freezer, client, seconds=600)
    assert asked.await_count == 6
    assert entry.state is ConfigEntryState.LOADED

    asked.side_effect = None
    await poll(hass, freezer, client, seconds=RUNS_SLOWEST_POLL_SECONDS)
    await poll(hass, freezer, client)
    assert asked.await_count == 8, "back to every five minutes"


@pytest.mark.parametrize(
    ("given", "too_soon", "then"),
    [
        (answer(poll=5), RUNS_POLL_SECONDS - 60, 60),
        (answer(poll=86400), RUNS_SLOWEST_POLL_SECONDS - 60, 60),
        # Nothing that runs: every half hour.
        (answer(sources=[]), RUNS_IDLE_POLL_SECONDS - 60, 60),
        # A Tag Historian without the endpoint: once an hour.
        (None, RUNS_SLOWEST_POLL_SECONDS - 60, 60),
    ],
)
async def test_how_often_it_asks_is_bounded(
    hass: HomeAssistant, freezer, given, too_soon: int, then: int
) -> None:
    _, client = await set_up(hass, given)
    await poll(hass, freezer, client, seconds=too_soon)
    assert client.async_get_finished_runs.await_count == 1
    await poll(hass, freezer, client, seconds=then)
    assert client.async_get_finished_runs.await_count == 2


async def test_an_older_tag_historian_adds_nothing_and_one_rolled_back_takes_nothing_away(
    hass: HomeAssistant, freezer
) -> None:
    entry, client = await set_up(hass, None)
    assert hass.states.async_entity_ids("event") == []

    client.async_get_finished_runs.return_value = answer()
    await reload(hass, entry, client)
    client.async_get_finished_runs.return_value = None
    await poll(hass, freezer, client)
    assert hass.states.get(HEATER_ENTITY).state == "unknown", "not named is not the same as gone"


# ---- An entry of the answer ------------------------------------------------------------


@pytest.mark.parametrize(
    "changes",
    [
        {"id": ""},
        {"id": 7},
        {"sourceId": None},
        {"startAt": "yesterday"},
        {"endAt": None},
        {"startAt": "2026-12-13T09:30:00Z", "endAt": "2026-12-13T08:30:00Z"},
    ],
)
def test_a_run_without_what_every_run_has_is_left_out(changes: dict) -> None:
    assert parse_run(ran(**changes)) is None


def test_an_entry_that_is_not_one_is_left_out() -> None:
    assert parse_run("finished") is None
    assert parse_source(None) is None
    assert parse_source({**heater(), "name": "  "}) is None
    assert parse_source({**heater(), "kind": "something later"}) is None
    assert parse_run(ran(energyKwh=True)).energy_kwh is None, "true is not a measurement"


async def test_one_unreadable_entry_does_not_take_the_others_with_it(
    hass: HomeAssistant, freezer
) -> None:
    _, client = await set_up(hass, answer())
    events = fired(hass)

    await poll(hass, freezer, client, answer(ran(endAt=None), "nonsense", second()))

    assert [state.attributes["run_id"] for state in events] == [OTHER_RUN]


def test_the_event_types_are_the_ones_every_language_names() -> None:
    translations = Path(__file__).parent.parent / "custom_components" / DOMAIN / "translations"
    for path in sorted(translations.glob("*.json")):
        words = json.loads(path.read_text(encoding="utf-8"))["entity"]["event"]["run"]
        assert "{name}" in words["name"], path.name
        assert set(words["state_attributes"]["event_type"]["state"]) == set(EVENT_TYPES), path.name


# ---- The request -------------------------------------------------------------------------


@pytest.fixture
def client(hass: HomeAssistant, aioclient_mock) -> TagHistorianClient:
    return TagHistorianClient(
        async_get_clientsession(hass), "api.taghistorian.com", "not-a-real-key"
    )


async def test_the_request_has_the_key_the_readings_are_sent_with_and_the_tag_of_the_answer_before(
    client, aioclient_mock
) -> None:
    body = answer(ran()).body
    aioclient_mock.get(RUNS_URL, json=body, headers={"ETag": 'W/"one"'})

    got = await client.async_get_finished_runs(None)

    assert got == FinishedRunsAnswer(body, 'W/"one"')
    headers = aioclient_mock.mock_calls[0][3]
    assert headers["Authorization"] == "Token not-a-real-key"
    assert "If-None-Match" not in headers

    aioclient_mock.clear_requests()
    aioclient_mock.get(RUNS_URL, status=304)
    assert await client.async_get_finished_runs('W/"one"') == FinishedRunsAnswer(None, 'W/"one"')
    assert aioclient_mock.mock_calls[0][3]["If-None-Match"] == 'W/"one"'


async def test_a_404_is_a_tag_historian_without_the_endpoint(client, aioclient_mock) -> None:
    aioclient_mock.get(RUNS_URL, status=404)

    assert await client.async_get_finished_runs(None) is None


@pytest.mark.parametrize(
    ("status", "error"),
    [
        (401, TagHistorianAuthError),
        (304, TagHistorianConnectionError),
        (429, TagHistorianConnectionError),
        (503, TagHistorianConnectionError),
    ],
)
async def test_any_other_refusal_is_a_read_that_failed(
    client, aioclient_mock, status, error
) -> None:
    aioclient_mock.get(RUNS_URL, status=status)

    with pytest.raises(error):
        await client.async_get_finished_runs(None)


@pytest.mark.parametrize("body", [[], {"error": "x"}, {"sources": [], "runs": None}, {"runs": []}])
async def test_an_answer_that_is_not_the_list_is_a_read_that_failed(
    client, aioclient_mock, body
) -> None:
    aioclient_mock.get(RUNS_URL, json=body)

    with pytest.raises(TagHistorianConnectionError):
        await client.async_get_finished_runs(None)


async def test_a_page_in_place_of_json_is_a_read_that_failed(client, aioclient_mock) -> None:
    aioclient_mock.get(RUNS_URL, text="<html>Sign in</html>")

    with pytest.raises(TagHistorianConnectionError):
        await client.async_get_finished_runs(None)
