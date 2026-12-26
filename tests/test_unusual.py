"""The Unusual binary sensors: what Tag Historian judged, and nothing else.

Every state here is an answer of ``GET /api/alerts/unusual/now`` as the API
gives it; the integration works nothing out. So the tests are about the edges:
no sensor without an answer for the tag, unavailable the moment the answer
stops having it, and a poll that never holds up the readings.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from unittest.mock import patch

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.util import dt as dt_util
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
    CONF_SEND_AS,
    DOMAIN,
)
from custom_components.tag_historian.unusual import (
    UNUSUAL_POLL_SECONDS,
    UNUSUAL_SLOWEST_POLL_SECONDS,
    parse_hour,
)

from .conftest import make_client, readme_automation

CLIENT_PATH = "custom_components.tag_historian.TagHistorianClient"
NOW_URL = "https://api.taghistorian.com/api/alerts/unusual/now?skip=0&take=1000"

POWER = "sensor.house_power"
ROOM = "sensor.living_room"


@pytest.fixture(autouse=True)
def enabled(request):
    """The sensors as somebody enabled them, but for the tests of what they are before that."""
    if "as_installed" in request.keywords:
        yield
        return
    with (
        patch(
            "custom_components.tag_historian.binary_sensor.UnusualSensor._attr_entity_registry_enabled_default",
            True,
        ),
        patch("custom_components.tag_historian.binary_sensor.any_shown", return_value=True),
    ):
        yield


def judged(tag: str = POWER, **changes) -> dict:
    """One tag as the API answers it: an hour far above its range, judged by the weather."""
    hour = {
        "tagName": tag,
        "unusual": True,
        "side": "above",
        "hourStart": "2026-12-13T09:00:00Z",
        "hourEnd": "2026-12-13T10:00:00Z",
        "value": 4120.5,
        "low": 300.0,
        "high": 3600.0,
        "normalLow": 1400.0,
        "normalHigh": 2500.0,
        "units": "W",
        "meter": False,
        "basis": ["timeOfDay", "dayType", "weather"],
        "outdoorC": -6.4,
        "held": False,
    }
    hour.update(changes)
    return hour


def inside(tag: str = POWER) -> dict:
    return judged(tag, unusual=False, side=None, value=2000.0)


def answer(*tags: dict, poll: int = 600) -> dict:
    return {
        "asOf": "2026-12-13T10:12:00Z",
        "pollSeconds": poll,
        "total": len(tags),
        "skip": 0,
        "take": 1000,
        "tags": list(tags),
    }


def make_entry(hass: HomeAssistant, entities: list[str], **options) -> MockConfigEntry:
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "api.taghistorian.com", CONF_API_KEY: "not-a-real-key"},
        options={CONF_ENTITIES: entities, CONF_MIN_INTERVAL: 10, **options},
        unique_id="11111111-2222-3333-4444-555555555555",
    )
    entry.add_to_hass(hass)
    return entry


async def set_up(hass: HomeAssistant, entry: MockConfigEntry, client) -> None:
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.LOADED


async def poll_again(hass: HomeAssistant, freezer, seconds: int = UNUSUAL_POLL_SECONDS) -> None:
    """Let ``seconds`` pass, and whatever was due in them run."""
    freezer.tick(timedelta(seconds=seconds))
    async_fire_time_changed(hass)
    await hass.async_block_till_done()


# ---- The entity ----------------------------------------------------------------


async def test_an_hour_far_outside_is_a_problem_with_the_hour_and_its_limits(
    hass: HomeAssistant,
) -> None:
    hass.states.async_set(POWER, "4120", {"friendly_name": "House power"})
    entry = make_entry(hass, [POWER, ROOM])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged())

    await set_up(hass, entry, client)

    state = hass.states.get("binary_sensor.house_power_unusual")
    assert state is not None
    assert state.state == "on"
    assert state.name == "Unusual: House power"
    assert state.attributes["device_class"] == "problem"
    assert state.attributes["value"] == 4120.5
    assert state.attributes["unit"] == "W"
    assert state.attributes["low"] == 300.0
    assert state.attributes["high"] == 3600.0
    assert state.attributes["normal_low"] == 1400.0
    assert state.attributes["normal_high"] == 2500.0
    assert state.attributes["hour"] == "2026-12-13T09:00:00+00:00"
    assert state.attributes["hour_end"] == "2026-12-13T10:00:00+00:00"
    assert state.attributes["side"] == "above"
    assert state.attributes["reasons"] == ["time_of_day", "day_type", "weather"]
    assert state.attributes["outdoor_temperature"] == -6.4
    assert state.attributes["held"] is False

    # No range has held for the room, so it has no sensor at all: not an "off".
    assert hass.states.get("binary_sensor.living_room_unusual") is None
    assert [
        e.entity_id
        for e in er.async_entries_for_config_entry(er.async_get(hass), entry.entry_id)
        if e.domain == "binary_sensor"
    ] == ["binary_sensor.house_power_unusual"]

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_an_hour_inside_is_off_and_says_only_the_reasons_it_was_judged_by(
    hass: HomeAssistant,
) -> None:
    entry = make_entry(hass, [POWER])
    client = make_client()
    by_season = inside()
    by_season["basis"] = ["timeOfDay", "dayType", "season"]
    del by_season["outdoorC"]
    client.async_get_unusual_now.return_value = answer(by_season)

    await set_up(hass, entry, client)

    state = hass.states.get("binary_sensor.house_power_unusual")
    assert state.state == "off"
    assert state.attributes["side"] is None
    assert state.attributes["reasons"] == ["time_of_day", "day_type", "season"]
    assert "outdoor_temperature" not in state.attributes

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_a_tag_gets_its_sensor_when_its_range_has_held_and_not_before(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass, [POWER, ROOM])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(inside())
    await set_up(hass, entry, client)
    assert hass.states.get("binary_sensor.living_room_unusual") is None

    client.async_get_unusual_now.return_value = answer(inside(), judged(ROOM, units="°C"))
    await poll_again(hass, freezer)

    assert hass.states.get("binary_sensor.living_room_unusual").state == "on"
    assert hass.states.get("binary_sensor.house_power_unusual").state == "off"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_an_hour_that_was_not_judged_is_unavailable_never_the_hour_before(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged())
    await set_up(hass, entry, client)
    assert hass.states.get("binary_sensor.house_power_unusual").state == "on"

    client.async_get_unusual_now.return_value = answer()
    await poll_again(hass, freezer)

    state = hass.states.get("binary_sensor.house_power_unusual")
    assert state.state == "unavailable"
    assert "value" not in state.attributes

    client.async_get_unusual_now.return_value = answer(inside())
    await poll_again(hass, freezer)
    assert hass.states.get("binary_sensor.house_power_unusual").state == "off"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_tag_names_are_matched_as_tag_historian_compares_them(
    hass: HomeAssistant,
) -> None:
    """Without regard to case; and an entity renamed in Home Assistant is its old tag."""
    entry = make_entry(
        hass, [POWER, "sensor.lounge"], **{CONF_SEND_AS: {"sensor.lounge": ROOM}}
    )
    client = make_client()
    # The rename is still waiting to be settled in Tag Historian (renames.py),
    # so the entity's readings go on into the old tag.
    client.async_get_tag_index.side_effect = TagHistorianConnectionError("no answer")
    client.async_get_unusual_now.return_value = answer(
        inside("Sensor.House_Power"), judged(ROOM)
    )

    await set_up(hass, entry, client)

    assert hass.states.get("binary_sensor.house_power_unusual").state == "off"
    assert hass.states.get("binary_sensor.lounge_unusual").state == "on"
    assert hass.states.get("binary_sensor.living_room_unusual") is None

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_a_sensor_goes_with_the_entity_when_it_is_no_longer_sent(
    hass: HomeAssistant,
) -> None:
    entry = make_entry(hass, [POWER, ROOM])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged(), judged(ROOM))
    await set_up(hass, entry, client)
    registry = er.async_get(hass)
    assert registry.async_get("binary_sensor.living_room_unusual") is not None

    with patch(CLIENT_PATH, return_value=client):
        hass.config_entries.async_update_entry(
            entry, options={CONF_ENTITIES: [POWER], CONF_MIN_INTERVAL: 10}
        )
        await hass.async_block_till_done()

    assert registry.async_get("binary_sensor.living_room_unusual") is None
    assert hass.states.get("binary_sensor.living_room_unusual") is None
    assert hass.states.get("binary_sensor.house_power_unusual").state == "on"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_after_a_restart_a_sensor_is_back_at_once_and_unavailable_until_answered(
    hass: HomeAssistant,
) -> None:
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged())
    await set_up(hass, entry, client)
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()

    # This time Tag Historian has nothing for it.
    client.async_get_unusual_now.return_value = answer()
    await set_up(hass, entry, client)

    assert hass.states.get("binary_sensor.house_power_unusual").state == "unavailable"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_after_a_restart_the_name_is_the_sources_even_before_the_source_has_a_state(
    hass: HomeAssistant,
) -> None:
    # Home Assistant sets this entry up before the source's own integration
    # has written a state: the name must not become the entity id and stay so.
    hass.states.async_set(POWER, "4120", {"friendly_name": "House power"})
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged())
    await set_up(hass, entry, client)
    assert hass.states.get("binary_sensor.house_power_unusual").name == "Unusual: House power"
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()

    hass.states.async_remove(POWER)
    await hass.async_block_till_done()
    await set_up(hass, entry, client)
    hass.states.async_set(POWER, "4100", {"friendly_name": "House power"})
    await hass.async_block_till_done()

    state = hass.states.get("binary_sensor.house_power_unusual")
    assert state.state == "on"
    assert state.name == "Unusual: House power"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_a_source_without_a_state_is_named_as_the_registry_names_it(
    hass: HomeAssistant,
) -> None:
    registry = er.async_get(hass)
    source = registry.async_get_or_create(
        "sensor", "meter", "house-power", suggested_object_id="house_power",
        original_name="House power",
    )
    assert source.entity_id == POWER
    # The name you gave it in Home Assistant wins, as it does for the source.
    other = registry.async_get_or_create(
        "sensor", "meter", "living-room", suggested_object_id="living_room",
        original_name="Temperature",
    )
    registry.async_update_entity(other.entity_id, name="Living room")
    assert other.entity_id == ROOM
    entry = make_entry(hass, [POWER, ROOM])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged(), judged(ROOM))

    await set_up(hass, entry, client)

    assert hass.states.get("binary_sensor.house_power_unusual").name == "Unusual: House power"
    assert hass.states.get("binary_sensor.living_room_unusual").name == "Unusual: Living room"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_the_name_follows_the_source_when_it_is_renamed(hass: HomeAssistant) -> None:
    hass.states.async_set(POWER, "4120", {"friendly_name": "House power"})
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged())
    await set_up(hass, entry, client)

    hass.states.async_set(POWER, "4120", {"friendly_name": "Whole house"})
    await hass.async_block_till_done()

    state = hass.states.get("binary_sensor.house_power_unusual")
    assert state.name == "Unusual: Whole house"
    assert state.state == "on"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_an_account_that_sends_nothing_asks_nothing(hass: HomeAssistant, freezer) -> None:
    entry = make_entry(hass, [])
    client = make_client()

    await set_up(hass, entry, client)
    await poll_again(hass, freezer)

    client.async_get_unusual_now.assert_not_awaited()
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


# ---- Until somebody wants one -----------------------------------------------------


@pytest.mark.as_installed
async def test_a_hundred_and_forty_series_with_a_range_are_listed_disabled_and_asked_for_once_an_hour(
    hass: HomeAssistant, freezer
) -> None:
    """The update must not put a hundred sensors on anybody's dashboard."""
    entities = [f"sensor.room_{n}" for n in range(140)]
    entry = make_entry(hass, entities)
    client = make_client()
    client.async_get_unusual_now.return_value = answer(*(judged(tag) for tag in entities))

    await set_up(hass, entry, client)

    assert hass.states.async_entity_ids("binary_sensor") == []
    registry = er.async_get(hass)
    listed = [
        e
        for e in er.async_entries_for_config_entry(registry, entry.entry_id)
        if e.domain == "binary_sensor"
    ]
    assert len(listed) == 140
    assert {e.disabled_by for e in listed} == {er.RegistryEntryDisabler.INTEGRATION}
    await poll_again(hass, freezer, 3000)
    assert client.async_get_unusual_now.await_count == 1
    await poll_again(hass, freezer, 600)
    assert client.async_get_unusual_now.await_count == 2

    # One is enabled: Home Assistant itself reloads the entry half a minute
    # later, and it alone is there.
    with patch(CLIENT_PATH, return_value=client):
        registry.async_update_entity("binary_sensor.room_7_unusual", disabled_by=None)
        await hass.async_block_till_done()
        await poll_again(hass, freezer, 31)
        await hass.async_block_till_done(wait_background_tasks=True)
    assert hass.states.async_entity_ids("binary_sensor") == ["binary_sensor.room_7_unusual"]
    assert hass.states.get("binary_sensor.room_7_unusual").state == "on"
    assert client.async_get_unusual_now.await_count == 3
    await poll_again(hass, freezer)
    assert client.async_get_unusual_now.await_count == 4, "somebody looks: every ten minutes"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


# ---- The README's automation --------------------------------------------------------


async def test_the_readme_automation_tells_of_a_freezer_that_is_unusually_warm_and_not_of_a_cold_one(
    hass: HomeAssistant, freezer
) -> None:
    source = "sensor.freezer_temperature"
    warm = judged(
        source, value=-11.26, low=-22.0, high=-14.0, normalLow=-19.52, normalHigh=-17.0, units="°C"
    )
    normal = judged(source, unusual=False, side=None, value=-18.0)
    cold = judged(source, side="below", value=-30.0)
    entry = make_entry(hass, [source])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(normal)
    await set_up(hass, entry, client)
    told = await readme_automation(hass, "## Tell me when the freezer is unusually warm")

    client.async_get_unusual_now.return_value = answer(cold)
    await poll_again(hass, freezer)
    assert told == []
    client.async_get_unusual_now.return_value = answer(normal)
    await poll_again(hass, freezer)
    client.async_get_unusual_now.return_value = answer(warm)
    await poll_again(hass, freezer)
    await poll_again(hass, freezer)

    message = {
        "title": "The freezer is unusually warm",
        "message": "-11.3 °C last hour. Normal then is -19.5 to -17.0.",
    }
    assert told == [message]

    # A read that fails, and a restart, are no new freezer: it is told once.
    client.async_get_unusual_now.side_effect = TagHistorianConnectionError("away")
    await poll_again(hass, freezer)
    assert hass.states.get("binary_sensor.freezer_temperature_unusual").state == "unavailable"
    client.async_get_unusual_now.side_effect = None
    await poll_again(hass, freezer, 2 * UNUSUAL_POLL_SECONDS)
    assert hass.states.get("binary_sensor.freezer_temperature_unusual").state == "on"
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
    assert hass.states.get("binary_sensor.freezer_temperature_unusual").state == "on"
    assert told == [message]

    # Normal, and warm again, is.
    client.async_get_unusual_now.return_value = answer(normal)
    await poll_again(hass, freezer)
    client.async_get_unusual_now.return_value = answer(warm)
    await poll_again(hass, freezer)
    assert told == [message, message]
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


# ---- The poll --------------------------------------------------------------------


async def test_a_read_that_never_answers_holds_up_neither_setup_nor_the_readings(
    hass: HomeAssistant,
) -> None:
    # A minute ago: the next one is not inside the minimum interval of it.
    hass.states.async_set(POWER, "100", timestamp=dt_util.utcnow().timestamp() - 60)
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_write.return_value = WriteResult(WriteOutcome.OK)
    never = asyncio.Event()

    async def _hangs():
        await never.wait()

    client.async_get_unusual_now.side_effect = _hangs

    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        # Not async_block_till_done: that would wait for the read this is about.
        await asyncio.sleep(0)
    assert entry.state is ConfigEntryState.LOADED
    client.async_get_unusual_now.assert_awaited()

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
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged())
    await set_up(hass, entry, client)
    assert client.async_get_unusual_now.await_count == 1

    client.async_get_unusual_now.side_effect = TagHistorianConnectionError("no answer")
    await poll_again(hass, freezer)
    assert client.async_get_unusual_now.await_count == 2
    assert hass.states.get("binary_sensor.house_power_unusual").state == "unavailable"

    # Twenty minutes now, not ten.
    await poll_again(hass, freezer)
    assert client.async_get_unusual_now.await_count == 2
    await poll_again(hass, freezer)
    assert client.async_get_unusual_now.await_count == 3

    # A key Tag Historian rejects is one more failure here; reauthentication is the quota poll's.
    client.async_get_unusual_now.side_effect = TagHistorianAuthError("rejected")
    await poll_again(hass, freezer, 2400)
    assert client.async_get_unusual_now.await_count == 4
    await poll_again(hass, freezer, 3000)
    assert client.async_get_unusual_now.await_count == 4, "never sooner than the hour allows"
    await poll_again(hass, freezer, 600)
    assert client.async_get_unusual_now.await_count == 5
    assert entry.state is ConfigEntryState.LOADED

    client.async_get_unusual_now.side_effect = None
    await poll_again(hass, freezer, UNUSUAL_SLOWEST_POLL_SECONDS)
    assert client.async_get_unusual_now.await_count == 6
    assert hass.states.get("binary_sensor.house_power_unusual").state == "on"
    await poll_again(hass, freezer)
    assert client.async_get_unusual_now.await_count == 7, "back to every ten minutes"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_it_never_asks_sooner_than_ten_minutes_whatever_the_answer_says(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged(), poll=5)
    await set_up(hass, entry, client)

    await poll_again(hass, freezer, 300)
    assert client.async_get_unusual_now.await_count == 1
    await poll_again(hass, freezer, 300)
    assert client.async_get_unusual_now.await_count == 2

    # And an API that asks for longer is given longer, up to the hour.
    client.async_get_unusual_now.return_value = answer(judged(), poll=86400)
    await poll_again(hass, freezer)
    assert client.async_get_unusual_now.await_count == 3
    await poll_again(hass, freezer, 3000)
    assert client.async_get_unusual_now.await_count == 3
    await poll_again(hass, freezer, 600)
    assert client.async_get_unusual_now.await_count == 4

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_a_tag_historian_without_the_endpoint_is_asked_once_an_hour_and_shows_nothing(
    hass: HomeAssistant, freezer
) -> None:
    entry = make_entry(hass, [POWER])
    client = make_client()
    client.async_get_unusual_now.return_value = None

    await set_up(hass, entry, client)
    await poll_again(hass, freezer)
    await poll_again(hass, freezer)

    assert client.async_get_unusual_now.await_count == 1
    assert hass.states.get("binary_sensor.house_power_unusual") is None
    await poll_again(hass, freezer, UNUSUAL_SLOWEST_POLL_SECONDS)
    assert client.async_get_unusual_now.await_count == 2

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


# ---- Reading the answer ------------------------------------------------------------


@pytest.mark.parametrize(
    "changes",
    [
        {"unusual": "true"},
        {"unusual": None},
        {"value": None},
        {"value": "4120.5"},
        {"value": True},
        {"low": float("nan")},
        {"high": float("inf")},
        {"normalLow": None},
        {"hourStart": "yesterday"},
        {"hourEnd": None},
        {"basis": []},
        {"basis": ["timeOfDay", "moonPhase"]},
        {"basis": "weather"},
        {"side": None},
        {"side": "sideways"},
        {"unusual": False},
        {"tagName": ""},
    ],
)
def test_an_entry_that_cannot_be_read_in_full_is_left_out(changes: dict) -> None:
    assert parse_hour(judged(**changes)) is None


def test_an_entry_that_is_not_an_object_is_left_out() -> None:
    assert parse_hour("sensor.house_power") is None
    assert parse_hour(None) is None


def test_an_entry_is_read_as_it_was_answered() -> None:
    hour = parse_hour(judged(hourStart="2026-12-13T09:00:00", units=""))

    assert hour.tag == POWER
    assert hour.unusual is True
    assert hour.hour_start.isoformat() == "2026-12-13T09:00:00+00:00", "no zone means UTC"
    assert hour.unit is None
    assert hour.reasons == ("time_of_day", "day_type", "weather")


async def test_one_unreadable_entry_does_not_take_the_others_with_it(
    hass: HomeAssistant,
) -> None:
    entry = make_entry(hass, [POWER, ROOM])
    client = make_client()
    client.async_get_unusual_now.return_value = answer(judged(value=None), inside(ROOM))

    await set_up(hass, entry, client)

    assert hass.states.get("binary_sensor.house_power_unusual") is None
    assert hass.states.get("binary_sensor.living_room_unusual").state == "off"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


# ---- The request ---------------------------------------------------------------------


@pytest.fixture
def client(hass: HomeAssistant, aioclient_mock) -> TagHistorianClient:
    return TagHistorianClient(
        async_get_clientsession(hass), "api.taghistorian.com", "not-a-real-key"
    )


async def test_the_request_is_one_get_with_the_key_the_readings_are_sent_with(
    client, aioclient_mock
) -> None:
    aioclient_mock.get(NOW_URL, json=answer(judged()))

    got = await client.async_get_unusual_now()

    assert got["tags"][0]["tagName"] == POWER
    method, url, _, headers = aioclient_mock.mock_calls[0]
    assert method == "GET"
    assert url.path == "/api/alerts/unusual/now"
    assert headers["Authorization"] == "Token not-a-real-key"


async def test_a_second_page_is_asked_for_only_when_the_first_says_there_is_more(
    client, aioclient_mock
) -> None:
    first = answer(judged())
    first["total"] = 2
    aioclient_mock.get(NOW_URL, json=first)
    aioclient_mock.get(NOW_URL.replace("skip=0", "skip=1"), json=answer(inside(ROOM)))

    got = await client.async_get_unusual_now()

    assert [tag["tagName"] for tag in got["tags"]] == [POWER, ROOM]
    assert len(aioclient_mock.mock_calls) == 2


async def test_a_404_is_a_tag_historian_without_the_endpoint(client, aioclient_mock) -> None:
    aioclient_mock.get(NOW_URL, status=404)

    assert await client.async_get_unusual_now() is None


@pytest.mark.parametrize("status", [429, 500, 502, 503])
async def test_any_other_refusal_is_a_read_that_failed(client, aioclient_mock, status) -> None:
    aioclient_mock.get(NOW_URL, status=status)

    with pytest.raises(TagHistorianConnectionError):
        await client.async_get_unusual_now()


async def test_a_rejected_key_is_said_to_be_one(client, aioclient_mock) -> None:
    aioclient_mock.get(NOW_URL, status=401)

    with pytest.raises(TagHistorianAuthError):
        await client.async_get_unusual_now()


@pytest.mark.parametrize("body", [[], {"tags": None}, {"error": "x"}])
async def test_an_answer_that_is_not_the_list_is_a_read_that_failed(
    client, aioclient_mock, body
) -> None:
    aioclient_mock.get(NOW_URL, json=body)

    with pytest.raises(TagHistorianConnectionError):
        await client.async_get_unusual_now()


async def test_a_page_in_place_of_json_is_a_read_that_failed(client, aioclient_mock) -> None:
    aioclient_mock.get(NOW_URL, text="<html>Sign in</html>")

    with pytest.raises(TagHistorianConnectionError):
        await client.async_get_unusual_now()
