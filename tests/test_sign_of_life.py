"""One state is said again while nothing changes - and it has to be true (sign_of_life.py).

A production line that stands still changes nothing, and what does not change
is not sent. After some minutes Tag Historian could not tell it from a Home
Assistant that had lost its network, and said so. So one of its states goes
once more every minute. What the tests here ask is less whether it goes than
when it does not: in an account without a line, for a device that is gone,
before a reading that waits, where somebody has an alarm on the tag, when the
day's readings run out - and that nothing takes it for a reading that was made
then.
"""

# ruff: noqa: F811
from __future__ import annotations

import asyncio
import copy
import os
import random
from collections import Counter
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from types import SimpleNamespace

import pytest
from homeassistant.core import HomeAssistant, State, callback
from homeassistant.helpers import issue_registry as ir
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import async_get_stats
from custom_components.tag_historian.api import (
    TagHistorianAnsweredError,
    TagHistorianAuthError,
    TagHistorianConnectionError,
    TagHistorianPermissionError,
    TagHistorianUnansweredError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import CONF_ENTITIES, CONF_SEND_AS
from custom_components.tag_historian.line_protocol import state_to_value
from custom_components.tag_historian.sign_of_life import Reports, SignOfLife, rank

from .conftest import STUB_QUOTA
from .test_no_loss import drain, kill, missed, put, spin
from .test_persistence import (  # noqa: F401 - the fixtures are used by name
    T0,
    _saved,
    entry,
    recorder,
    started,
)
from .test_present_state import (  # noqa: F401 - the fixtures are used by name
    Account,
    account,
    chosen,
    pass_time,
    restart,
    stood,
)

RUNNING = "binary_sensor.filler_running"
SPEED = "sensor.filler_speed"
BOTTLES = "sensor.filler_bottles"
HALL = "sensor.hall_temperature"
LINE = (RUNNING, SPEED, BOTTLES, HALL)


def stand(hass: HomeAssistant, since: timedelta = timedelta(hours=1)) -> None:
    """The line has stood for so long, and nothing of it changes."""
    stood(hass, RUNNING, "off", since, device_class="running")
    stood(hass, SPEED, 0, since, unit_of_measurement="m/min", state_class="measurement")
    stood(hass, BOTTLES, 5120, since, state_class="total_increasing")
    stood(
        hass, HALL, 19.4, since, unit_of_measurement="°C", device_class="temperature",
        state_class="measurement",
    )


async def change(hass: HomeAssistant, entity_id: str, value) -> None:
    """The entity reports a state. What it is stays as it was."""
    hass.states.async_set(entity_id, str(value), hass.states.get(entity_id).attributes)
    await spin(3)


async def minutes(hass: HomeAssistant, freezer, count: int) -> None:
    for _ in range(count):
        await pass_time(hass, freezer, 60)


def second() -> int:
    return int(dt_util.utcnow().timestamp())


def why_not(hass: HomeAssistant) -> str:
    return async_get_stats(hass, "test_entry").no_sign_of_life


@pytest.fixture
async def line(hass: HomeAssistant, account: Account, chosen, freezer) -> MockConfigEntry:
    """A line that stands still, set up, with its four present states delivered."""
    freezer.move_to(T0)
    stand(hass)
    made = await chosen(*LINE)
    await pass_time(hass, freezer, 3)
    assert len(account.readings) == 4
    account.mark()
    return made


# --------------------------------------------------------------------------
# Only where there is a production line
# --------------------------------------------------------------------------


async def test_a_house_without_a_line_is_as_quiet_as_it_is(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """Tag Historian learns how long it rests at night, and waits for that before it tells anybody.

    One that is heard every minute of every night would be waited for no longer
    than it has to be, and the first night one of its devices was unavailable
    its owner would be told that Home Assistant had stopped sending.
    """
    freezer.move_to(T0)
    account.has_line = False
    stand(hass)
    made = await chosen(*LINE)
    await minutes(hass, freezer, 60)
    assert sorted(tag for tag, _, _ in account.readings) == sorted(LINE)
    assert why_not(hass) == "the account has no production line"
    client = made.runtime_data.client
    assert 2 <= client.async_has_lines.await_count <= 5, "somebody may build one"
    assert client.async_get_alarm_tags.await_count == 0

    account.mark()
    account.has_line = True
    await minutes(hass, freezer, 17)
    assert account.fresh[-1] == (RUNNING, 0.0, second() - 1)
    assert why_not(hass) == ""


async def test_when_the_line_is_deleted_it_stops_and_the_one_it_was_does_not_fall_silent(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Tag Historian has learnt to hear it, and would tell somebody that it has gone quiet."""
    await minutes(hass, freezer, 5)
    account.has_line = False
    await minutes(hass, freezer, 17)
    account.mark()
    await minutes(hass, freezer, 60)
    assert account.fresh == []
    start = second()
    for bottle in range(1, 121):
        await change(hass, BOTTLES, 5120 + bottle)
        await pass_time(hass, freezer, 30)
    assert 2 <= sum(tag == RUNNING and stamp > start for tag, _, stamp in account.fresh) <= 3

    # And it is no more said of one with an alarm on it than with a line.
    account.alarms = {RUNNING}
    await minutes(hass, freezer, 17)
    start = second()
    for bottle in range(121, 241):
        await change(hass, BOTTLES, 5120 + bottle)
        await pass_time(hass, freezer, 30)
    assert [stamp for tag, _, stamp in account.fresh if tag == RUNNING and stamp > start] == []


# --------------------------------------------------------------------------
# It goes
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "now",
    [
        T0,
        datetime(2026, 10, 25, 0, 50, tzinfo=UTC),  # summer time ends in Europe in ten minutes
        datetime(2026, 12, 31, 23, 50, tzinfo=UTC),
        datetime(2028, 2, 29, 23, 50, tzinfo=UTC),
    ],
    ids=lambda now: f"{now:%Y-%m-%d}",
)
async def test_while_a_line_stands_one_of_its_states_is_said_again_every_minute(
    hass: HomeAssistant, account: Account, chosen, freezer, now: datetime
) -> None:
    freezer.move_to(now)
    stand(hass)
    await chosen(*LINE)
    await pass_time(hass, freezer, 3)
    assert sorted(tag for tag, _, _ in account.readings) == sorted(LINE)

    for minute in range(1, 21):
        await pass_time(hass, freezer, 60)
        # The machine's own signal, as it is, for the second that has just passed.
        assert account.readings[-1] == (RUNNING, 0.0, second() - 1)
        assert len(account.readings) == len(LINE) + minute


async def test_it_is_no_reading_anywhere_here(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    before = _saved(hass_storage)["acked"]
    await minutes(hass, freezer, 10)
    assert len(account.fresh) == 10

    stats = async_get_stats(hass, line.entry_id)
    assert (stats.sent, stats.queued, stats.backfilled) == (4, 0, 0)
    assert _saved(hass_storage)["acked"] == before, "the watermark stays where it was"
    assert _saved(hass_storage)["held"] == []
    assert stats.signs_of_life == 10
    attributes = line.runtime_data.forwarder.stats
    assert (attributes.sign_of_life_entity, attributes.no_sign_of_life) == (RUNNING, "")


async def test_the_diagnostic_sensors_say_which_and_how_many(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await minutes(hass, freezer, 3)
    state = hass.states.get("sensor.tag_historian_readings_sent")
    assert state.state == "4"
    assert state.attributes["signs_of_life"] >= 2
    assert state.attributes["sign_of_life_entity"] == RUNNING
    assert state.attributes["no_sign_of_life_because"] is None


async def test_a_line_that_stands_for_a_weekend_does_not_fill_the_disk_here(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """The count moves every minute, and every state written goes to Home Assistant's own recorder."""
    await minutes(hass, freezer, 2)
    account.mark()
    written: Counter[str] = Counter()
    hass.bus.async_listen(
        "state_changed", callback(lambda event: written.update([event.data["entity_id"]]))
    )
    await minutes(hass, freezer, 30)
    assert len(account.fresh) == 30
    assert written["sensor.tag_historian_readings_queued"] == 0
    assert written["sensor.tag_historian_readings_dropped"] == 0
    state = hass.states.get("sensor.tag_historian_readings_sent")
    assert "signs_of_life" in state.state_info["unrecorded_attributes"]


@pytest.mark.parametrize("what", ["it is lost", "another changes"])
async def test_what_happens_while_it_is_asked_about_alarms_counts(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, what: str
) -> None:
    gate = asyncio.Event()
    asked = asyncio.Event()

    async def slow() -> set[str]:
        asked.set()
        await gate.wait()
        return set()

    line.runtime_data.client.async_get_alarm_tags.side_effect = slow
    freezer.tick(timedelta(seconds=60))
    async_fire_time_changed(hass, dt_util.utcnow())
    await asked.wait()
    if what == "it is lost":
        await change(hass, RUNNING, "unavailable")
    else:
        await change(hass, SPEED, 40)
    gate.set()
    await spin(50)
    assert account.fresh == []
    assert why_not(hass) == (
        f"{RUNNING} is unavailable"
        if what == "it is lost"
        else "readings are waiting to be sent"
    )


async def test_a_house_that_talks_sends_none(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    for degrees in range(200):
        await change(hass, HALL, 10 + degrees / 10)
        await pass_time(hass, freezer, 30)
    assert {tag for tag, _, _ in account.fresh} == {HALL}
    assert async_get_stats(hass, line.entry_id).signs_of_life == 0


async def test_it_stops_when_the_line_runs_and_says_the_new_state_when_it_stands_again(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await minutes(hass, freezer, 2)
    await change(hass, RUNNING, "on")
    started_at = second()
    await pass_time(hass, freezer, 2)
    assert account.fresh[-1] == (RUNNING, 1.0, started_at)
    for bottle in range(1, 30):
        await change(hass, BOTTLES, 5120 + bottle)
        await pass_time(hass, freezer, 10)
    assert [r for r in account.fresh if r[2] > started_at and r[0] != BOTTLES] == []

    # The infeed is blocked: it runs, and nothing comes.
    await minutes(hass, freezer, 3)
    assert account.fresh[-1] == (RUNNING, 1.0, second() - 1)


async def test_it_goes_to_the_tag_of_a_renamed_entity(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Renamed in Home Assistant, and not yet in Tag Historian (renames.py)."""
    old = "binary_sensor.its_old_name"
    line.runtime_data.client.async_get_tag_index.return_value = {old: old}
    hass.config_entries.async_update_entry(line, options={**line.options, CONF_SEND_AS: {RUNNING: old}})
    await hass.async_block_till_done()
    await minutes(hass, freezer, 3)
    assert {tag for tag, _, _ in account.fresh} == {old}


# --------------------------------------------------------------------------
# It never vouches for what is gone
# --------------------------------------------------------------------------


@pytest.mark.parametrize("gone", ["unavailable", "unknown", "", None])
@pytest.mark.parametrize("entity_id", LINE)
async def test_none_while_any_entity_it_has_readings_of_is_lost(
    hass: HomeAssistant,
    account: Account,
    line: MockConfigEntry,
    freezer,
    entity_id: str,
    gone: str | None,
) -> None:
    """Tag Historian holds a lost machine's last state for as long as it hears from the source."""
    await minutes(hass, freezer, 2)
    count = len(account.fresh)
    was = hass.states.get(entity_id)
    if gone is None:
        hass.states.async_remove(entity_id)
    else:
        hass.states.async_set(entity_id, gone, was.attributes)
    await spin(3)
    await minutes(hass, freezer, 20)
    assert len(account.fresh) == count
    assert entity_id in why_not(hass)

    hass.states.async_set(entity_id, was.state, was.attributes)
    await spin(3)
    await minutes(hass, freezer, 3)
    assert len(account.fresh) >= count + 3, "its own state, and then a minute at a time again"
    assert why_not(hass) == ""


async def test_an_entity_it_has_never_had_a_reading_of_does_not_matter(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """There is no last state of it that Tag Historian could go on with."""
    freezer.move_to(T0)
    stand(hass)
    stood(hass, SPEED, "unavailable", timedelta(days=9))
    await chosen(*LINE)
    await minutes(hass, freezer, 3)
    assert account.readings[-1] == (RUNNING, 0.0, second() - 1)


async def test_none_when_home_assistant_no_longer_hears_from_one_that_kept_saying_the_same(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Pushed every ten seconds, the same again: that moves last_reported and nothing else."""

    async def heard(count: int) -> None:
        for _ in range(count):
            await change(hass, SPEED, 0)
            await pass_time(hass, freezer, 10)

    await heard(60)
    assert account.fresh[-1][0] == RUNNING
    assert [tag for tag, _, _ in account.fresh if tag == SPEED] == []

    # The gateway is switched off, and Home Assistant holds on to the last state.
    await minutes(hass, freezer, 4)
    assert why_not(hass) == "", "a few minutes are nothing yet"
    await minutes(hass, freezer, 4)
    count = len(account.fresh)
    assert why_not(hass) == f"{SPEED} has stopped reporting"
    await minutes(hass, freezer, 60)
    assert len(account.fresh) == count

    await heard(1)
    await minutes(hass, freezer, 2)
    assert len(account.fresh) >= count + 2


async def test_what_an_entity_used_to_do_is_forgotten_when_it_has_been_away(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Its device was set up anew, and now only says what changes. That is no fault of it."""
    for _ in range(60):
        await change(hass, SPEED, 0)
        await pass_time(hass, freezer, 10)
    await change(hass, SPEED, "unavailable")
    await minutes(hass, freezer, 2)
    await change(hass, SPEED, 0)
    await pass_time(hass, freezer, 5)
    account.mark()
    await minutes(hass, freezer, 20)
    assert why_not(hass) == ""
    assert len(account.fresh) >= 19


@pytest.mark.parametrize("apart", [30, 600, 3600])
async def test_one_that_says_the_same_seldom_is_waited_for_as_long_as_it_takes(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, apart: int
) -> None:
    due = 0
    for minute in range(60 * 12):
        if minute * 60 >= due:
            await change(hass, SPEED, 0)
            due += apart
        await pass_time(hass, freezer, 60)
    assert len(account.fresh) == 60 * 12, "never once taken to have stopped"


def test_last_reported_says_nothing_of_one_that_is_written_only_when_it_changes() -> None:
    """Most integrations. It changed all day, a word at a time, and is quiet at night."""
    at = T0.timestamp()

    def state(value: int, seconds: float) -> State:
        when = datetime.fromtimestamp(at + seconds, UTC)
        return State(SPEED, str(value), last_changed=when, last_reported=when, last_updated=when)

    reports = Reports(at)
    for minute in range(1, 600):
        reports.note(state(minute, minute * 60))
        reports.note(state(minute, minute * 60))
    assert reports.again == 0
    assert not reports.stopped(at + 600 * 60 + 7 * 86400)


async def test_with_no_network_nothing_goes_and_none_of_it_is_made_up_for_afterwards(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await minutes(hass, freezer, 2)
    count = len(account.fresh)
    account.down = True
    lost_at = second()
    await minutes(hass, freezer, 30)
    assert why_not(hass) != ""
    account.down = False
    back_at = second()
    await minutes(hass, freezer, 3)

    stamps = [stamp for _, _, stamp in account.fresh[count:]]
    assert len(stamps) == 3
    assert [s for s in stamps if lost_at <= s < back_at] == [], "the outage stays to be seen"
    stats = async_get_stats(hass, line.entry_id)
    assert (stats.queued, stats.dropped_inflight, stats.dropped_quota) == (0, 0, 0)


async def test_a_write_that_got_no_answer_puts_nothing_in_doubt(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    async def never(_body: str) -> None:
        raise TagHistorianUnansweredError("timed out")

    account.before = never
    await minutes(hass, freezer, 2)
    account.before = None
    asked = account.asked
    await change(hass, RUNNING, "on")
    changed_at = second()
    await pass_time(hass, freezer, 2)
    assert account.fresh[-1] == (RUNNING, 1.0, changed_at), "at once, and nothing asked first"
    assert account.asked == asked


# --------------------------------------------------------------------------
# Which entity
# --------------------------------------------------------------------------


def _state(entity_id: str, value: str, **attributes) -> State:
    return State(entity_id, value, attributes)


@pytest.mark.parametrize(
    ("state", "value", "expected"),
    [
        # Home Assistant's own.
        (_state("input_boolean.shift", "on"), 1.0, 0),
        (_state("input_number.crew", "3"), 3.0, 0),
        (_state("automation.lights", "on"), 1.0, 0),
        (_state("script.wash", "off"), 0.0, 0),
        (_state("sun.sun", "below_horizon"), 0.0, 0),
        # An on/off signal, on or off.
        (_state("switch.pump", "on"), 1.0, 1),
        (_state("light.hall", "off"), 0.0, 1),
        (_state("fan.hall", "off"), 0.0, 1),
        (_state(RUNNING, "on", device_class="running"), 1.0, 1),
        (_state("binary_sensor.capper", "off"), 0.0, 1),
        (_state("binary_sensor.capper_fault", "off", device_class="problem"), 0.0, 1),
        # Those that live on a battery, and those a life may hang on.
        (_state("binary_sensor.door", "off", device_class="door"), 0.0, None),
        (_state("binary_sensor.window", "off", device_class="window"), 0.0, None),
        (_state("binary_sensor.leak", "off", device_class="moisture"), 0.0, None),
        (_state("binary_sensor.smoke", "off", device_class="smoke"), 0.0, None),
        (_state("binary_sensor.motion", "off", device_class="motion"), 0.0, None),
        (_state("binary_sensor.battery", "off", device_class="battery"), 0.0, None),
        (_state("cover.gate", "closed", device_class="gate"), 0.0, None),
        # A signal written as a number.
        (_state("sensor.filler_runs", "0"), 0.0, 2),
        (_state("sensor.filler_runs", "1", state_class="measurement"), 1.0, 2),
        (_state("sensor.filler_mode", "7"), 7.0, None),
        # Nothing, while nothing runs.
        (_state(SPEED, "0", unit_of_measurement="m/min", state_class="measurement"), 0.0, 3),
        (_state("sensor.plug", "0.0", unit_of_measurement="W", device_class="power"), 0.0, 3),
        (_state("sensor.motor", "0", unit_of_measurement="A", device_class="current"), 0.0, 3),
        (_state("sensor.flow", "0", unit_of_measurement="L/min", device_class="volume_flow_rate"), 0.0, 3),
        # The same, running: it was measured, and nobody has measured it since.
        (_state(SPEED, "37.5", unit_of_measurement="m/min"), 37.5, None),
        (_state("sensor.plug", "4.1", unit_of_measurement="W", device_class="power"), 4.1, None),
        # Measured, and 0 is a value like any other.
        (_state(HALL, "19.4", unit_of_measurement="°C", device_class="temperature"), 19.4, None),
        (_state(HALL, "0", unit_of_measurement="°C", device_class="temperature"), 0.0, None),
        (_state("sensor.outside", "0", unit_of_measurement="°C"), 0.0, None),
        (_state("sensor.tank", "0", unit_of_measurement="%"), 0.0, None),
        (_state("sensor.phone", "0", unit_of_measurement="%", device_class="battery"), 0.0, None),
        # What counts, at whatever it stands.
        (_state(BOTTLES, "5120", state_class="total_increasing"), 5120.0, None),
        (_state(BOTTLES, "0", state_class="total_increasing"), 0.0, None),
        (_state("sensor.saldo", "0", state_class="total", unit_of_measurement="kWh"), 0.0, None),
        (_state("sensor.heat", "0", unit_of_measurement="kWh", device_class="energy"), 0.0, None),
        (_state("counter.boxes", "0"), 0.0, None),
        # Set on a device, by whoever set it.
        (_state("number.setpoint", "21"), 21.0, None),
    ],
    ids=lambda given: f"{given.entity_id}={given.state}" if isinstance(given, State) else "",
)
def test_which_states_can_be_said_again(state: State, value: float, expected: int | None) -> None:
    assert rank(state, value) == expected


async def test_where_nothing_selected_can_be_said_again_nothing_is(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    stand(hass)
    await chosen(BOTTLES, HALL)
    await minutes(hass, freezer, 20)
    assert sorted(tag for tag, _, _ in account.readings) == [BOTTLES, HALL]
    assert why_not(hass) == "none of the selected entities can be said again"


async def test_the_best_one_and_among_equals_the_one_heard_from_last(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    stand(hass)
    stood(hass, "binary_sensor.capper_running", "off", timedelta(minutes=5), device_class="running")
    made = await chosen(*LINE, "binary_sensor.capper_running")
    await minutes(hass, freezer, 3)
    assert account.readings[-1][0] == "binary_sensor.capper_running"

    # The same one from then on, whichever is heard from later.
    await change(hass, RUNNING, "off")
    await minutes(hass, freezer, 3)
    assert account.readings[-1][0] == "binary_sensor.capper_running"

    # A helper is better, and is not there for the asking: the usual one will do.
    stood(hass, "input_boolean.shift", "on", timedelta(hours=1))
    hass.config_entries.async_update_entry(
        made,
        options={**made.options, CONF_ENTITIES: [*made.options[CONF_ENTITIES], "input_boolean.shift"]},
    )
    await hass.async_block_till_done()
    await minutes(hass, freezer, 3)
    assert account.readings[-1][0] == "binary_sensor.capper_running"


async def test_a_speed_that_stands_does_while_it_stands_and_another_when_it_does_not(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    stand(hass)
    stood(hass, "sensor.capper_speed", 0, timedelta(hours=3), unit_of_measurement="m/min")
    await chosen(SPEED, "sensor.capper_speed", BOTTLES)
    await minutes(hass, freezer, 3)
    assert account.readings[-1] == (SPEED, 0.0, second() - 1)

    await change(hass, SPEED, 12.5)
    await minutes(hass, freezer, 3)
    assert account.readings[-1] == ("sensor.capper_speed", 0.0, second() - 1)

    await change(hass, "sensor.capper_speed", 12.5)
    count = len(account.stored) + 1
    await minutes(hass, freezer, 5)
    assert len(account.stored) == count, "both run: a speed is not said again"


# --------------------------------------------------------------------------
# Somebody's alarm
# --------------------------------------------------------------------------


async def test_never_one_whose_tag_somebody_has_an_alarm_on(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """ "No data for" is there to say that the tag has gone quiet."""
    account.alarms = {RUNNING}
    await minutes(hass, freezer, 3)
    assert {tag for tag, _, _ in account.fresh} == {SPEED}

    # Made while it is being said again: heard of within a quarter of an hour.
    account.alarms = {RUNNING, SPEED}
    await minutes(hass, freezer, 16)
    count = len(account.fresh)
    await minutes(hass, freezer, 5)
    assert len(account.fresh) == count
    assert why_not(hass) == "none of the selected entities can be said again"


async def test_an_alarm_on_a_tag_that_was_renamed_in_tag_historian_is_found(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    account.alarms = {"Filler.Running"}
    client = line.runtime_data.client
    client.async_get_tag_index.return_value = {
        "Filler.Running": "Filler.Running",
        RUNNING: "Filler.Running",
        SPEED: SPEED,
    }
    await minutes(hass, freezer, 3)
    assert {tag for tag, _, _ in account.fresh} == {SPEED}


@pytest.mark.parametrize("what", ["alarm_tags", "lines"])
@pytest.mark.parametrize(
    ("refusal", "asked"),
    [
        (TagHistorianConnectionError("down"), 10),
        (TagHistorianAnsweredError("it answered 404"), 1),
        (TagHistorianPermissionError("not for this key"), 1),
        (TagHistorianAuthError("not this key"), 1),
        (RuntimeError("not a list"), 10),
    ],
    ids=lambda given: type(given).__name__ if isinstance(given, Exception) else "",
)
async def test_nothing_is_said_again_before_it_is_known_which_tags_have_an_alarm(
    hass: HomeAssistant,
    account: Account,
    line: MockConfigEntry,
    freezer,
    refusal,
    asked: int,
    what: str,
) -> None:
    """Nor before it is known whether there is a line at all."""
    client = line.runtime_data.client
    question, answer, why = {
        "alarm_tags": (
            client.async_get_alarm_tags,
            account.async_get_alarm_tags,
            "Tag Historian has not said which tags have an alarm",
        ),
        "lines": (
            client.async_has_lines,
            account.async_has_lines,
            "Tag Historian has not said whether there is a production line",
        ),
    }[what]
    question.side_effect = refusal
    question.reset_mock()
    await minutes(hass, freezer, 10)
    assert account.fresh == []
    assert why_not(hass) == why
    assert question.await_count == asked, "an answer is not asked for every minute"

    question.side_effect = answer
    await minutes(hass, freezer, 7)
    assert account.fresh[-1] == (RUNNING, 0.0, second() - 1)


# --------------------------------------------------------------------------
# The day's readings
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("a_day", "min_interval", "apart"),
    [
        (120000, 10, 60),  # a twentieth would be one every fifteen seconds
        (7200, 10, 240),  # a twentieth: 360 a day
        (120000, 90, 180),  # "at most" on the review screen: one in 90 seconds
        (120000, 0, 60),
    ],
)
async def test_how_often_follows_from_what_the_account_may_send(
    hass: HomeAssistant,
    account: Account,
    chosen,
    freezer,
    a_day: int,
    min_interval: int,
    apart: int,
) -> None:
    freezer.move_to(T0)
    account.a_day, account.today = a_day, 0
    stand(hass)
    await chosen(*LINE, min_interval=min_interval)
    await minutes(hass, freezer, 121)
    stamps = [stamp for tag, _, stamp in account.readings if tag == RUNNING][1:]
    assert {late - early for early, late in pairwise(stamps)} == {apart}


async def test_none_before_the_plan_is_known_and_none_when_little_is_left_of_the_day(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    stand(hass)
    account.a_day = 0
    made = await chosen(*LINE)
    await minutes(hass, freezer, 10)
    assert len(account.stored) == 4
    assert "how many readings a day" in why_not(hass)

    account.a_day, account.today = 120000, 108000
    await made.runtime_data.coordinator.async_refresh()
    await minutes(hass, freezer, 10)
    assert len(account.stored) == 4
    assert why_not(hass) == "few of today's readings are left"

    account.today = 107999
    await made.runtime_data.coordinator.async_refresh()
    await minutes(hass, freezer, 3)
    assert len(account.stored) > 4


# --------------------------------------------------------------------------
# After everything else
# --------------------------------------------------------------------------


async def test_never_before_a_reading_that_waits(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await minutes(hass, freezer, 2)
    count = len(account.fresh)
    wait = True

    async def busy(body: str) -> WriteResult | None:
        return WriteResult(WriteOutcome.UNAVAILABLE, retry_after=30) if wait else None

    account.before = busy
    await change(hass, SPEED, 40)
    changed_at = second()
    await minutes(hass, freezer, 10)
    assert len(account.fresh) == count
    assert why_not(hass) == "readings are waiting to be sent"
    wait = False
    await minutes(hass, freezer, 1)
    assert account.fresh[count] == (SPEED, 40.0, changed_at)
    await minutes(hass, freezer, 2)
    assert account.fresh[-1] == (RUNNING, 0.0, second() - 1)


@pytest.mark.parametrize(
    ("answer", "waits"),
    [
        (WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=1800, message="spent"), 30),
        (WriteResult(WriteOutcome.BACK_PRESSURE, retry_after=300, message="busy"), 5),
        (WriteResult(WriteOutcome.UNAVAILABLE, retry_after=600, message="soon"), 10),
        (WriteResult(WriteOutcome.FORBIDDEN, message="confirm your address"), 15),
        (WriteResult(WriteOutcome.ALL_AHEAD, message="your clock is ahead"), 15),
        (WriteResult(WriteOutcome.REJECTED, message="no"), 15),
        (WriteResult(WriteOutcome.SERVER_ERROR, message="500"), 1),
    ],
    ids=lambda given: given.outcome.value if isinstance(given, WriteResult) else "",
)
async def test_told_to_wait_it_waits_and_says_nothing_to_anybody(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, answer, waits: int
) -> None:
    asked: list[int] = []

    async def refuse(_body: str) -> WriteResult | None:
        asked.append(second())
        return answer if len(asked) == 1 else None

    account.before = refuse
    await minutes(hass, freezer, 1)
    assert len(asked) == 1
    assert why_not(hass) == answer.message
    stats = async_get_stats(hass, line.entry_id)
    assert (stats.queued, stats.dropped_quota, stats.dropped_ahead, stats.last_error) == (0, 0, 0, "")
    await minutes(hass, freezer, waits + 1)
    assert asked[1] - asked[0] in (waits * 60, waits * 60 + 60)
    assert ir.async_get(hass).issues == {}
    assert not hass.config_entries.flow.async_progress()

    # And what is a reading is not held up by it.
    assert account.fresh != []


async def test_a_key_that_is_no_longer_taken_is_not_tried_every_minute(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    tried = 0

    async def refused(_body: str) -> None:
        nonlocal tried
        tried += 1
        raise TagHistorianAuthError("/api/v2/write")

    account.before = refused
    await minutes(hass, freezer, 14)
    assert tried == 1
    assert "API key" in why_not(hass)


async def test_a_tag_that_is_not_there_any_more_is_left_alone_and_another_taken(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    async def gone(body: str) -> WriteResult | None:
        if "entity_id=filler_running " in body:
            return WriteResult(
                WriteOutcome.PARTIAL_TAG_QUOTA, skipped_tags=[RUNNING], dropped_points=1, message="full"
            )
        return None

    account.before = gone
    await minutes(hass, freezer, 5)
    assert {tag for tag, _, _ in account.fresh} == {SPEED}
    assert len(account.fresh) == 4
    assert ir.async_get(hass).issues == {}


async def test_a_change_while_it_is_on_its_way_goes_right_after_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    gate = asyncio.Event()
    arrived = asyncio.Event()

    async def slow(_body: str) -> None:
        arrived.set()
        await gate.wait()

    account.before = slow
    freezer.tick(timedelta(seconds=60))
    async_fire_time_changed(hass, dt_util.utcnow())
    await arrived.wait()
    await change(hass, RUNNING, "on")
    changed_at = second()
    freezer.tick(timedelta(seconds=3))
    async_fire_time_changed(hass, dt_util.utcnow())
    await spin(50)
    assert account.requests == 2, "the four present states, and this one: nothing beside it"

    account.before = None
    gate.set()
    await spin(50)
    await pass_time(hass, freezer, 2)
    assert account.fresh == [(RUNNING, 0.0, changed_at - 1), (RUNNING, 1.0, changed_at)]


async def test_a_stop_while_it_is_on_its_way_waits_for_it_and_sends_what_came_meanwhile(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    gate = asyncio.Event()
    arrived = asyncio.Event()

    async def slow(_body: str) -> None:
        arrived.set()
        await gate.wait()

    account.before = slow
    freezer.tick(timedelta(seconds=60))
    async_fire_time_changed(hass, dt_util.utcnow())
    await arrived.wait()
    await change(hass, RUNNING, "on")
    unload = hass.async_create_task(hass.config_entries.async_unload(line.entry_id))
    await spin(50)
    assert not unload.done()
    account.before = None
    gate.set()
    assert await unload
    assert [value for tag, value, _ in account.fresh if tag == RUNNING] == [0.0, 1.0]
    assert async_get_stats(hass, line.entry_id).dropped_shutdown == 0


async def test_with_the_clock_put_back_none_goes_that_is_older_than_what_is_there(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """It was ten minutes ahead. What was said for a second still to come is not said for an earlier one."""
    await minutes(hass, freezer, 3)
    assert {tag for tag, _, _ in account.fresh} == {RUNNING}
    count = len(account.fresh)
    freezer.move_to(dt_util.utcnow() - timedelta(minutes=10))
    # Timers go by another clock, which nobody puts back.
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=12))
    await hass.async_block_till_done()
    await minutes(hass, freezer, 9)
    assert {tag for tag, _, _ in account.fresh[count:]} == {SPEED}, "one that can be said for now"
    assert len(account.fresh) >= count + 9
    await minutes(hass, freezer, 25)
    for entity_id in (RUNNING, SPEED):
        stamps = [stamp for tag, _, stamp in account.fresh if tag == entity_id]
        assert stamps == sorted(set(stamps)), "never one that is older than the last"


# --------------------------------------------------------------------------
# Kept up: a tag that has been heard every minute does not go quiet
# --------------------------------------------------------------------------


async def test_one_that_was_said_again_is_heard_now_and_then_while_the_others_talk(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await minutes(hass, freezer, 5)
    await change(hass, RUNNING, "on")
    await pass_time(hass, freezer, 5)
    account.mark()

    # A shift: the line runs, and its running signal has nothing to say.
    start = second()
    for bottle in range(1, 8 * 60 * 2 + 1):
        await change(hass, BOTTLES, 5120 + bottle)
        await pass_time(hass, freezer, 30)
    heard = [start, *(stamp for tag, _, stamp in account.fresh if tag == RUNNING), second()]
    assert {value for tag, value, _ in account.fresh if tag == RUNNING} == {1.0}
    longest = max(late - early for early, late in pairwise(heard))
    assert longest < 30 * 60, "Tag Historian waits for half an hour at the least"
    assert len(heard) - 2 <= 24, "and three an hour are enough"
    assert [tag for tag, _, _ in account.fresh if tag not in (RUNNING, BOTTLES)] == []


async def test_what_is_kept_up_takes_no_more_than_its_share_of_the_day_either(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    account.a_day, account.today = 1200, 0
    stand(hass)
    await chosen(*LINE)
    await minutes(hass, freezer, 30)
    assert account.readings[-1][0] == RUNNING
    account.mark()
    for degrees in range(8 * 60):
        await change(hass, HALL, 10 + degrees / 10)
        await minutes(hass, freezer, 1)
    a_twentieth = 1200 / 20
    assert 1 <= sum(tag == RUNNING for tag, _, _ in account.fresh) <= a_twentieth / 3


async def test_it_is_kept_up_after_a_restart_too(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    await minutes(hass, freezer, 5)
    assert _saved(hass_storage)["said_again"] == [RUNNING]
    await restart(hass, line, freezer, *LINE)
    stand(hass, timedelta(seconds=1))
    await spin(3)
    await pass_time(hass, freezer, 5)
    account.mark()
    start = second()
    for bottle in range(1, 121):
        await change(hass, BOTTLES, 5120 + bottle)
        await pass_time(hass, freezer, 30)
    others = [(tag, stamp - start) for tag, _, stamp in account.fresh if tag != BOTTLES]
    assert {tag for tag, _ in others} == {RUNNING}
    assert max(late - early for early, late in pairwise([0, *(s for _, s in others), 3600])) < 1800


async def test_a_measured_value_is_not_kept_up(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """It was at 0 for the night, and that was said again. 12.5 it is not said for."""
    freezer.move_to(T0)
    stand(hass)
    await chosen(SPEED, BOTTLES)
    await minutes(hass, freezer, 5)
    await change(hass, SPEED, 12.5)
    await pass_time(hass, freezer, 5)
    account.mark()
    for bottle in range(1, 121):
        await change(hass, BOTTLES, 5120 + bottle)
        await pass_time(hass, freezer, 30)
    assert {tag for tag, _, _ in account.fresh} == {BOTTLES}


async def test_an_entity_no_longer_selected_is_not_said_again(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    await minutes(hass, freezer, 5)
    account.mark()
    hass.config_entries.async_update_entry(
        line, options={**line.options, CONF_ENTITIES: [SPEED, BOTTLES, HALL]}
    )
    await hass.async_block_till_done()
    await minutes(hass, freezer, 5)
    assert {tag for tag, _, _ in account.fresh} == {SPEED}
    assert _saved(hass_storage)["said_again"] == [SPEED]


# --------------------------------------------------------------------------
# What it leaves behind
# --------------------------------------------------------------------------


async def test_after_a_crash_none_goes_before_tag_historian_has_said_what_it_has(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """It would be the newest there is of the entity, and what was not stored would seem to have been."""
    key = f"tag_historian.{line.entry_id}.forwarder"
    await minutes(hass, freezer, 6)
    disk = copy.deepcopy(hass_storage[key])
    assert disk["data"]["clean"] is False
    assert await hass.config_entries.async_unload(line.entry_id)
    await hass.async_block_till_done()
    hass_storage[key] = disk

    account.cannot_tell = TagHistorianConnectionError("a gateway in front of it")
    assert await hass.config_entries.async_setup(line.entry_id)
    await hass.async_block_till_done()
    account.mark()
    await minutes(hass, freezer, 5)
    assert account.fresh == []
    assert why_not(hass) == "the forwarder is not done with what came before"
    account.cannot_tell = None
    await minutes(hass, freezer, 3)
    assert account.fresh[-1] == (RUNNING, 0.0, second() - 1)


async def test_what_earlier_runs_left_goes_before_the_one_that_is_kept_up(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Each run's part goes by itself. That the first has been taken is no turn for anything else."""
    await minutes(hass, freezer, 5)
    account.down = True
    left = 0
    for _run in range(2):
        for _ in range(15):
            left += 1
            await change(hass, BOTTLES, 5120 + left)
            await minutes(hass, freezer, 1)
        assert await hass.config_entries.async_reload(line.entry_id)
        await hass.async_block_till_done()
    account.down = False
    account.mark()
    await minutes(hass, freezer, 4)
    tags = [tag for tag, _, _ in account.fresh]
    assert tags[:left] == [BOTTLES] * left
    assert set(tags[left:]) == {RUNNING}


async def test_a_state_that_never_went_as_a_reading_is_not_said(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """It started while the integration was off, and there is no recorder to read it from.

    Said for now, Tag Historian would have it start now.
    """
    await minutes(hass, freezer, 3)
    assert await hass.config_entries.async_unload(line.entry_id)
    await hass.async_block_till_done()
    freezer.tick(timedelta(seconds=30))
    await change(hass, RUNNING, "on")
    freezer.tick(timedelta(seconds=30))
    account.mark()
    assert await hass.config_entries.async_setup(line.entry_id)
    await hass.async_block_till_done()
    await minutes(hass, freezer, 5)
    assert {tag for tag, _, _ in account.fresh} == {SPEED}
    await change(hass, RUNNING, "off")
    stopped_at = second()
    await minutes(hass, freezer, 2)
    assert (RUNNING, 0.0, stopped_at) in account.fresh


async def test_none_goes_before_what_is_being_read_back(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, recorder, freezer, monkeypatch
) -> None:
    """The recorder of a small computer can take its time."""
    gate = asyncio.Event()

    async def slow(hass: HomeAssistant, entity_id: str, start: datetime, end: datetime):
        await gate.wait()
        return await recorder.read(hass, entity_id, start, end)

    monkeypatch.setattr("custom_components.tag_historian.history.async_recorded_states", slow)
    await minutes(hass, freezer, 3)
    assert await hass.config_entries.async_unload(line.entry_id)
    await hass.async_block_till_done()
    account.mark()
    missed(hass, recorder, freezer, BOTTLES, 5121)
    changed_at = second()
    missed(hass, recorder, freezer, BOTTLES, 5122)
    freezer.tick(timedelta(seconds=5))
    assert await hass.config_entries.async_setup(line.entry_id)
    for _ in range(5):
        freezer.tick(timedelta(seconds=60))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin()
    assert account.fresh == []
    assert why_not(hass) == "the forwarder is not done with what came before"
    gate.set()
    await minutes(hass, freezer, 3)
    assert account.fresh[:2] == [
        (BOTTLES, 5121.0, changed_at),
        (BOTTLES, 5122.0, changed_at + 20),
    ]
    assert account.fresh[-1] == (RUNNING, 0.0, second() - 1)


async def test_a_crash_after_it_loses_nothing_and_sends_nothing_twice(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, recorder, freezer, hass_storage
) -> None:
    """Asked what it has, Tag Historian answers with the one that was said again. What came after is newer."""
    key = f"tag_historian.{line.entry_id}.forwarder"
    recorder.record(RUNNING, "off", T0 - timedelta(hours=1))
    await minutes(hass, freezer, 5)
    disk = copy.deepcopy(hass_storage[key])
    assert disk["data"]["clean"] is False

    # Changed, and killed before anything of it was sent.
    account.down = True
    await change(hass, RUNNING, "on")
    changed_at = dt_util.utcnow()
    recorder.record(RUNNING, "on", changed_at)
    await pass_time(hass, freezer, 2)
    assert await hass.config_entries.async_unload(line.entry_id)
    await hass.async_block_till_done()
    hass_storage[key] = disk

    account.down = False
    freezer.tick(timedelta(seconds=30))
    assert await hass.config_entries.async_setup(line.entry_id)
    await hass.async_block_till_done()
    await minutes(hass, freezer, 3)
    mine = [(value, stamp) for tag, value, stamp in account.fresh if tag == RUNNING]
    assert mine.count((1.0, int(changed_at.timestamp()))) == 1
    assert [stamp for _, stamp in mine] == sorted(stamp for _, stamp in mine)


@pytest.mark.parametrize("seed", range(int(os.environ.get("NO_LOSS_SEEDS", "40"))))
async def test_whatever_happens_every_reading_goes_once_and_what_is_said_again_was_true(
    hass: HomeAssistant, started, recorder, freezer, hass_storage, entry, seed: int
) -> None:
    """Changes, quiet hours, outages, answers that never came, stops, crashes, and devices that are lost."""
    freezer.move_to(T0)
    dice = random.Random(f"sign of life {seed}")
    server = Account()
    # When each of what is stored was taken.
    taken: list[float] = []
    count, on = 100, False
    entities = [RUNNING, BOTTLES]
    # When each was in no state that Home Assistant had: [from, to).
    lost: dict[str, list[list[float]]] = {entity_id: [] for entity_id in entities}

    def lose(entity_id: str) -> None:
        if not lost[entity_id] or lost[entity_id][-1][1] != float("inf"):
            lost[entity_id].append([dt_util.utcnow().timestamp(), float("inf")])

    def back(entity_id: str) -> None:
        if lost[entity_id] and lost[entity_id][-1][1] == float("inf"):
            lost[entity_id][-1][1] = dt_util.utcnow().timestamp()

    async def write(body: str) -> WriteResult:
        try:
            return await Account.async_write(server, body)
        finally:
            now = dt_util.utcnow().timestamp()
            taken.extend([now] * (len(server.stored) - len(taken)))

    async def trouble(body: str) -> WriteResult | None:
        kind = dice.choice(["ok"] * 8 + ["lost", "landed", "error", "busy"])
        if kind == "landed":
            server.stored.extend(body.splitlines())
        if kind in ("lost", "landed"):
            raise TagHistorianUnansweredError("cut off")
        if kind == "error":
            return WriteResult(WriteOutcome.SERVER_ERROR, message="500")
        if kind == "busy":
            return WriteResult(WriteOutcome.UNAVAILABLE, retry_after=5)
        return None

    async def begin():
        forwarder = await started(server, entities=entities)
        life = SignOfLife(
            hass, entry, server, forwarder, SimpleNamespace(data=STUB_QUOTA), entities, 0
        )
        return forwarder, life.async_start()

    server.before, server.async_write = trouble, write
    forwarder, stop = await begin()
    for _ in range(50):
        step = dice.choice(
            ["change"] * 4 + ["quiet"] * 5 + ["down", "up", "stop", "kill", "lose", "line"]
        )
        if step == "change":
            # Never two of one entity in the same second: after a crash those
            # cannot be told apart, and one is counted (test_no_loss.py).
            if dice.random() < 0.4:
                on = not on
                await put(hass, recorder, freezer, RUNNING, "on" if on else "off", dice.choice([0.3, 7]))
                back(RUNNING)
            count += 1
            await put(hass, recorder, freezer, BOTTLES, count, dice.choice([1, 2, 20, 90]))
            back(BOTTLES)
        elif step == "quiet":
            await drain(hass, freezer, dice.choice([1, 3, 8, 30]))
        elif step in ("down", "up"):
            server.down = step == "down"
        elif step == "line":
            server.has_line = dice.random() < 0.8
        elif step == "lose":
            entity_id = dice.choice(entities)
            if hass.states.get(entity_id) is not None:
                await put(hass, recorder, freezer, entity_id, "unavailable", 3)
                lose(entity_id)
        else:
            stop()
            if step == "stop":
                await forwarder.async_shutdown()
            else:
                kill(forwarder, hass_storage)
            if dice.random() < 0.5:
                for entity_id in entities:
                    hass.states.async_remove(entity_id)
                    lose(entity_id)
            for _ in range(dice.randrange(3)):
                count += 1
                missed(hass, recorder, freezer, BOTTLES, count, dice.choice([2, 90]))
                back(BOTTLES)
            freezer.tick(timedelta(seconds=dice.choice([1, 45])))
            forwarder, stop = await begin()
            await spin()
    server.before = None
    server.down = False
    await drain(hass, freezer, 60)
    stop()
    assert (forwarder.stats.dropped_quota, forwarder.stats.dropped_inflight) == (0, 0)
    assert (forwarder.stats.queued, forwarder.stats.gaps_not_read) == (0, 0)

    def value_of(state) -> float | None:
        return state_to_value(state.state, state.entity_id.partition(".")[0])

    made: dict[str, dict[int, float]] = {}
    for entity_id in entities:
        made[entity_id] = {
            int(state.last_updated.timestamp()): value
            for state in recorder.states.get(entity_id, [])
            if (value := value_of(state)) is not None
        }
        got = [(stamp, value) for tag, value, stamp in server.readings if tag == entity_id]
        assert [stamp for stamp, _ in got] == sorted(stamp for stamp, _ in got), "oldest first"
        for reading in made[entity_id].items():
            assert got.count(reading) == 1, f"the reading of {reading[0]}"

    talked, has = 0.0, set()
    for (entity_id, value, stamp), at in zip(server.readings, taken, strict=True):
        if stamp in made[entity_id]:
            talked = at
            has.add(entity_id)
            continue
        states = recorder.states[entity_id]
        stood = [state for state in states if state.last_updated.timestamp() < stamp + 1][-1]
        assert value_of(stood) == value, f"{entity_id} was not in that state at {stamp}"
        gone = [e for e in has if any(first <= stamp < last for first, last in lost[e])]
        # What is kept up goes right after what the others had to say, and only then.
        assert entity_id not in gone and (not gone or at == talked), f"{gone} was lost at {stamp}"
