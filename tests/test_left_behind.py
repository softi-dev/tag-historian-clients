"""No entity is left on an older value, whatever became of the reading that said the newer one.

A door is shut, and stays shut. Tag Historian has it open until it is told, and
nothing tells it a second time by itself. In tests/test_present_state.py the day's
allowance was spent when it was shut. These are the other ways for its reading to
get lost:

* nobody listened: Home Assistant restarted, the integration was reloaded or
  disabled, or the door was not selected for a while. The recorder has it, unless it
  leaves the door out, or cannot be read, or there is none;
* a write that is answered with errors is let go of in the end;
* the answer to a write is lost, and nobody can say whether it was stored;
* the clock was ahead when the door was shut;
* Home Assistant was killed, and nobody can say what it had sent;
* there is more in the file than the buffer holds.

The state it is in is sent then, once. And not where Tag Historian has it.
"""

# ruff: noqa: F811
from __future__ import annotations

import asyncio
import copy
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import pytest
from homeassistant.config_entries import ConfigEntryDisabler
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import forwarder as forwarder_module
from custom_components.tag_historian.api import (
    TagHistorianPermissionError,
    TagHistorianUnansweredError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import CONF_ENTITIES, CONF_MIN_INTERVAL

from .conftest import STUB_QUOTA
from .test_importer import ImportClient, make_importer
from .test_no_loss import drain, later, put, spin
from .test_persistence import DOOR, POWER, T0, recorder  # noqa: F401 - the fixture is used by name
from .test_present_state import (
    FILE,
    FORBIDDEN,
    PRODUCT,
    Account,
    account,  # noqa: F401 - the fixture is used by name
    chosen,  # noqa: F401 - the fixture is used by name
    closed,
    of,
    pass_time,
    shut,  # noqa: F401 - the fixture is used by name
    stood,
)

RECORDED = "custom_components.tag_historian.history.async_recorded_states"
# One that stays as it is through all of it, and is sent once.
STILL = "sensor.setpoint"
HALL = "sensor.hall_temperature"
ERROR = WriteResult(WriteOutcome.SERVER_ERROR, message="internal error")
kept = pytest.mark.parametrize("keeps", [True, False], ids=["recorded", "left out"])


@pytest.fixture
async def seen_open(hass: HomeAssistant, account: Account, chosen, freezer) -> MockConfigEntry:
    """Tag Historian has the door open."""
    freezer.move_to(T0)
    stood(hass, DOOR, "on", timedelta(minutes=5))
    stood(hass, STILL, 21, timedelta(minutes=5))
    stood(hass, POWER, 10, timedelta(minutes=1))
    made = await chosen(DOOR, STILL, POWER, min_interval=0)
    await pass_time(hass, freezer, 5)
    assert account.shown(DOOR) == 1.0
    return made


async def goes_shut(hass: HomeAssistant, recorder=None, **attributes) -> int:
    """The door is shut now: when that is. It is in the recorder if one is given."""
    now = dt_util.utcnow()
    hass.states.async_set(DOOR, "off", attributes or None)
    if recorder is not None:
        recorder.record(DOOR, "off", now, **attributes)
    await hass.async_block_till_done()
    return int(now.timestamp())


async def all_is_well(hass: HomeAssistant, account: Account, freezer) -> None:
    """Everything is taken, and another entity has something to send now and then."""
    account.before = None
    for value in range(50, 60):
        hass.states.async_set(POWER, str(value))
        await hass.async_block_till_done()
        await pass_time(hass, freezer, 40)
    assert of(account, POWER)[-1][0] == 59.0
    assert len(of(account, STILL)) <= 1


# --------------------------------------------------------------------------
# Nobody listened
# --------------------------------------------------------------------------


@kept
@pytest.mark.parametrize("why", ["reload", "restart", "disabled", "not chosen"])
async def test_shut_while_nobody_listened(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, why: str, keeps: bool
) -> None:
    async def choose(*entities: str) -> None:
        options = {**seen_open.options, CONF_ENTITIES: list(entities)}
        hass.config_entries.async_update_entry(seen_open, options=options)
        await pass_time(hass, freezer, 60)

    disabled = hass.config_entries.async_set_disabled_by
    if why == "not chosen":
        await choose(STILL, POWER)
    elif why == "disabled":
        await disabled(seen_open.entry_id, ConfigEntryDisabler.USER)
    else:
        assert await hass.config_entries.async_unload(seen_open.entry_id)
    if why == "restart":
        for entity_id in (DOOR, POWER):
            hass.states.async_remove(entity_id)
    freezer.tick(timedelta(seconds=1 if why == "reload" else 3600))
    at = await goes_shut(hass, recorder if keeps else None)
    freezer.tick(timedelta(seconds=30))

    if why == "not chosen":
        await choose(DOOR, STILL, POWER)
    elif why == "disabled":
        await disabled(seen_open.entry_id, None)
    else:
        assert await hass.config_entries.async_setup(seen_open.entry_id)
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]

    # What Tag Historian has it as already is not sent once more after the next one.
    assert await hass.config_entries.async_reload(seen_open.entry_id)
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]


async def test_shut_while_nobody_listened_and_there_is_no_recorder(
    hass: HomeAssistant, account: Account, seen_open, freezer
) -> None:
    assert await hass.config_entries.async_unload(seen_open.entry_id)
    freezer.tick(timedelta(seconds=60))
    at = await goes_shut(hass)
    freezer.tick(timedelta(seconds=30))
    for _ in range(2):
        assert await hass.config_entries.async_setup(seen_open.entry_id)
        await all_is_well(hass, account, freezer)
        assert of(account, DOOR)[1:] == [(0.0, at)]
        assert await hass.config_entries.async_unload(seen_open.entry_id)


async def test_that_only_its_battery_was_read_meanwhile_says_nothing(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer
) -> None:
    """The recorder has nothing of it, as for one it leaves out. The door is as it was sent."""
    assert await hass.config_entries.async_unload(seen_open.entry_id)
    freezer.tick(timedelta(seconds=60))
    hass.states.async_set(DOOR, "on", {"battery": 79})
    freezer.tick(timedelta(seconds=1))
    assert await hass.config_entries.async_setup(seen_open.entry_id)
    await all_is_well(hass, account, freezer)
    assert len(of(account, DOOR)) == 1


async def test_shut_during_a_reload_and_the_recorder_cannot_be_read(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, monkeypatch
) -> None:
    async def is_locked(*_args) -> None:
        raise RuntimeError("database is locked")

    monkeypatch.setattr(RECORDED, is_locked)
    assert await hass.config_entries.async_unload(seen_open.entry_id)
    freezer.tick(timedelta(seconds=1))
    at = await goes_shut(hass)
    freezer.tick(timedelta(seconds=1))
    assert await hass.config_entries.async_setup(seen_open.entry_id)
    for _ in range(25):
        freezer.tick(timedelta(seconds=31))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin(60)
    assert seen_open.runtime_data.forwarder.stats.gaps_not_read == 3, "it is given up"
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]


# --------------------------------------------------------------------------
# Nothing but errors
# --------------------------------------------------------------------------


@pytest.mark.parametrize("after", ["an hour", "a day"])
async def test_shut_while_every_write_was_answered_with_an_error(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, after: str
) -> None:
    """A batch is let go of after a day of it - and one reading that others wait behind after an hour."""
    closed(account, ERROR)
    at = await goes_shut(hass, recorder)
    await pass_time(hass, freezer, 5)
    if after == "an hour":
        # A reload: what is held from before it goes by itself, before anything newer.
        options = {**seen_open.options, CONF_MIN_INTERVAL: 1}
        hass.config_entries.async_update_entry(seen_open, options=options)
        await pass_time(hass, freezer, 5)
    for value in (11, 12):
        await put(hass, recorder, freezer, POWER, value)
    began = dt_util.utcnow()
    stats = seen_open.runtime_data.forwarder.stats
    while not stats.dropped_quota:
        freezer.tick(timedelta(seconds=61))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin(12)
        assert dt_util.utcnow() - began < timedelta(hours=25)
    lasted = (dt_util.utcnow() - began).total_seconds() / 3600
    assert lasted > 23 if after == "a day" else 0.9 < lasted < 3
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]


async def test_one_that_cannot_be_taken_is_not_tried_for_ever(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer
) -> None:
    """It is the reading that gets the error, every time, and not whatever is sent. The state it is in would too."""
    tried: list[str] = []

    async def not_the_door(body: str) -> WriteResult | None:
        if "entity_id=back_door" not in body:
            return None
        tried.append(body)
        return ERROR

    account.before = not_the_door
    await goes_shut(hass, recorder)
    stats = seen_open.runtime_data.forwarder.stats
    for value in range(20, 500):
        if stats.dropped_quota:
            break
        await put(hass, recorder, freezer, POWER, value)
        await pass_time(hass, freezer, 40)
    assert stats.dropped_quota == 1
    until_then = len(tried)
    for value in range(500, 560):
        await put(hass, recorder, freezer, POWER, value)
        await pass_time(hass, freezer, 120)
    assert len(tried) == until_then
    assert of(account, POWER)[-1][0] == 559.0


# --------------------------------------------------------------------------
# A write without an answer
# --------------------------------------------------------------------------


async def test_shut_and_nobody_can_say_whether_that_was_stored(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, caplog
) -> None:
    """A proxy lets the writes through, and not the question of what Tag Historian has."""

    async def no_answer(_body: str) -> None:
        raise TagHistorianUnansweredError("no answer in 10 seconds")

    account.before = no_answer
    account.cannot_tell = TagHistorianPermissionError("403")
    at = await goes_shut(hass, recorder)
    await pass_time(hass, freezer, 5)
    account.before = None
    stats = seen_open.runtime_data.forwarder.stats
    for _ in range(100):
        await pass_time(hass, freezer, 40)
    assert stats.dropped_inflight == 1, "counted: it may not have been"
    (said,) = [record.getMessage() for record in caplog.records if "could not say" in record.getMessage()]
    assert "not sent again" not in said and "present state is sent" in said
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]


@kept
async def test_killed_and_nobody_can_say_and_shut_before_it_listened_again(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, hass_storage, keeps: bool
) -> None:
    """All of the minutes after what was last written down may have been sent: that too is not."""
    for _ in range(10):
        await pass_time(hass, freezer, 31)
    disk = copy.deepcopy(hass_storage[FILE])
    assert await hass.config_entries.async_unload(seen_open.entry_id)
    hass_storage[FILE] = disk
    freezer.tick(timedelta(seconds=60))
    at = await goes_shut(hass, recorder if keeps else None)
    freezer.tick(timedelta(seconds=20))
    account.cannot_tell = TagHistorianPermissionError("403")
    assert await hass.config_entries.async_setup(seen_open.entry_id)
    for _ in range(100):
        await pass_time(hass, freezer, 60)
    assert seen_open.runtime_data.forwarder.stats.dropped_inflight == 1
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]


def stored_without_an_answer(account: Account, of_what: str) -> Callable[[str], Awaitable[None]]:
    """The first write with something of that entity is stored, and its answer lost."""
    lost: list[str] = []

    async def before(body: str) -> None:
        if of_what in body and not lost:
            lost.append(body)
            account.stored.extend(body.splitlines())
            raise TagHistorianUnansweredError("no answer in 10 seconds")

    return before


@pytest.mark.parametrize("line", [False, True], ids=["no line", "a line goes by it"])
async def test_the_state_that_makes_up_for_it_is_stored_and_the_answer_lost(
    hass: HomeAssistant, account: Account, shut, freezer, line: bool
) -> None:
    """Tag Historian is asked, and has it: it is not sent again, and not counted as lost either."""
    if line:
        account.line = {DOOR, POWER}
    entry, at = await shut()
    account.before = stored_without_an_answer(account, "entity_id=back_door")
    for _ in range(4):
        await pass_time(hass, freezer, 900)
    for _ in range(10):
        await pass_time(hass, freezer, 40)
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]
    assert entry.runtime_data.forwarder.stats.dropped_inflight == 0


async def test_stored_with_the_answer_lost_and_pushed_out_while_it_waited(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, monkeypatch
) -> None:
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
    lands = stored_without_an_answer(account, "entity_id=back_door")
    answers = asyncio.Event()

    async def slowly(body: str) -> None:
        await answers.wait()
        await lands(body)

    account.before = slowly
    at = await goes_shut(hass, recorder)
    freezer.tick(timedelta(seconds=2))
    async_fire_time_changed(hass, dt_util.utcnow())
    await spin(20)
    for value in range(11, 15):
        await put(hass, recorder, freezer, POWER, value, 1)
    answers.set()
    await spin(20)
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]


# --------------------------------------------------------------------------
# A clock that was ahead
# --------------------------------------------------------------------------


def by_its_clock(account: Account, wrong: dict[str, timedelta]) -> list[int]:
    """Tag Historian has another time than Home Assistant. When something of the door was tried."""
    tried: list[int] = []

    async def before(body: str) -> WriteResult | None:
        now = int((dt_util.utcnow() - wrong["by"]).timestamp())
        lines = body.splitlines()
        tried.extend(now for line in lines if "entity_id=back_door" in line)
        refused = [line for line in lines if int(line.rsplit(" ", 1)[1]) > now + 600]
        if not refused:
            return None
        account.stored.extend(line for line in lines if line not in refused)
        return WriteResult(
            WriteOutcome.ALL_AHEAD if refused == lines else WriteOutcome.PARTIAL_REFUSED,
            message="ahead",
            refused_ahead=len(refused),
            ahead_after=now + 600,
        )

    account.before = before
    return tried


@pytest.mark.parametrize("quiet", [False, True], ids=["others change", "nothing else does"])
@pytest.mark.parametrize("ahead", [timedelta(minutes=11), timedelta(hours=2)], ids=str)
async def test_shut_by_a_clock_that_was_ahead(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, ahead, quiet: bool
) -> None:
    """It goes when the clock is right, and with the time it is: the other one has not been."""
    wrong = {"by": ahead}
    tried = by_its_clock(account, wrong)
    freezer.tick(ahead)
    await goes_shut(hass, recorder)
    await pass_time(hass, freezer, 5)
    for value in range(20, 30):
        hass.states.async_set(POWER, str(value))
        await hass.async_block_till_done()
        await pass_time(hass, freezer, 20)
    # A jump of two hours is one in which the account's numbers are read.
    assert len(tried) == 1 + (ahead > timedelta(hours=1)), "not over and over while the clock is wrong"
    assert seen_open.runtime_data.forwarder.stats.dropped_ahead == 10 + len(tried)

    wrong["by"] = timedelta(0)
    freezer.move_to(dt_util.utcnow() - ahead)
    right_again = int(dt_util.utcnow().timestamp())
    for value in range(30, 60):
        if not quiet or value == 30:
            hass.states.async_set(POWER, str(value))
            await hass.async_block_till_done()
        await pass_time(hass, freezer, 60)
    ((value, at),) = of(account, DOOR)[1:]
    assert value == 0.0 and right_again <= at <= right_again + 30 * 60
    assert of(account, POWER)[-1][0] == (30.0 if quiet else 59.0)


@pytest.mark.parametrize("why", ["started with it ahead", "reloaded once it was right"])
async def test_nothing_is_sent_but_what_the_clock_was_ahead_for(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, why: str
) -> None:
    """No write has been taken since the start, and nothing else changes that would bring one."""
    ahead = timedelta(minutes=20)
    wrong = {"by": ahead}
    by_its_clock(account, wrong)
    if why == "started with it ahead":
        assert await hass.config_entries.async_unload(seen_open.entry_id)
    freezer.tick(ahead)
    await goes_shut(hass, recorder)
    if why == "started with it ahead":
        freezer.tick(timedelta(seconds=20))
        assert await hass.config_entries.async_setup(seen_open.entry_id)
    for _ in range(3):
        await pass_time(hass, freezer, 5)
    assert seen_open.runtime_data.forwarder.stats.dropped_ahead >= 1

    wrong["by"] = timedelta(0)
    freezer.move_to(dt_util.utcnow() - ahead)
    if why == "reloaded once it was right":
        assert await hass.config_entries.async_reload(seen_open.entry_id)
    for _ in range(60):  # the timers of a test wait for the clock that was put back
        await pass_time(hass, freezer, 60)
    assert [value for value, _ in of(account, DOOR)] == [1.0, 0.0]


async def test_an_older_state_that_a_gap_ended_on_does_not_make_up_for_it(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch
) -> None:
    """An outage longer than the buffer, by a clock three hours ahead that is then put right.

    What the pass had not come to yet is read up to when it began. The last of that
    waits for its interval, goes, and is taken. It is not the state the entity is in.
    """
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
    monkeypatch.setattr(forwarder_module, "BACKFILL_BATCH_SIZE", 1)
    freezer.move_to(T0)
    stood(hass, DOOR, "on", timedelta(minutes=5))
    stood(hass, HALL, 19, timedelta(minutes=5))
    stood(hass, POWER, 10, timedelta(minutes=1))
    made = await chosen(DOOR, HALL, POWER, min_interval=20)
    await pass_time(hass, freezer, 60)

    freezer.tick(timedelta(hours=3))
    account.down = True
    for door in ("off", "on"):
        await put(hass, recorder, freezer, DOOR, door, 21)
    await put(hass, recorder, freezer, HALL, 20, 21)
    await put(hass, recorder, freezer, HALL, 22, 4)
    for value in range(11, 14):
        await put(hass, recorder, freezer, POWER, value, 21)
    held = made.runtime_data.forwarder
    assert held._backfill_running and HALL in held._unread, "it waits for room"
    await put(hass, recorder, freezer, HALL, 49, 21)
    for value in range(14, 19):
        await put(hass, recorder, freezer, POWER, value, 21)
    assert HALL in held._left_behind and held._oldest_held(HALL) is None

    freezer.move_to(dt_util.utcnow() - timedelta(hours=3))
    account.down = False
    await later(hass, 3 * 3600 + 61)  # a test's timers would wait for the clock
    await drain(hass, freezer, 10)
    assert of(account, HALL)[-1][0] == 20.0
    freezer.tick(timedelta(hours=3))
    await drain(hass, freezer, 40)
    assert [value for value, _ in of(account, HALL)] == [19.0, 20.0, 22.0, 49.0]


@pytest.mark.parametrize("first", [1, 6, 11, 14])
@pytest.mark.parametrize("ahead", [11, 20])
async def test_it_takes_no_longer_than_the_readme_says(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, ahead: int, first: int
) -> None:
    """Half an hour for all of them, at whatever minute the account's numbers happen to be read."""
    freezer.move_to(T0)
    doors = [f"binary_sensor.door_{number}" for number in range(6)]
    for door in doors:
        stood(hass, door, "on", timedelta(minutes=5))
    made = await chosen(*doors, min_interval=0)
    await pass_time(hass, freezer, 5)
    wrong = {"by": timedelta(minutes=ahead)}
    by_its_clock(account, wrong)
    freezer.tick(wrong["by"])
    for door in doors:
        hass.states.async_set(door, "off")
        recorder.record(door, "off", dt_util.utcnow())
    await hass.async_block_till_done()
    await pass_time(hass, freezer, 5)
    held = made.runtime_data.forwarder
    assert held.stats.dropped_ahead == 6
    freezer.move_to(dt_util.utcnow() - wrong["by"])
    wrong["by"] = timedelta(0)
    made.runtime_data.coordinator.on_answer = None
    await later(hass, ahead * 60 + 61)  # a test's timers would wait for the clock
    for minute in range(1, 31):
        await pass_time(hass, freezer, 60)
        if minute % 15 == first:
            held.async_quota_read(STUB_QUOTA)
            await drain(hass, freezer, 1)
    assert [account.shown(door) for door in doors] == [0.0] * 6


@kept
@pytest.mark.parametrize("changes", [True, False], ids=["shut", "as it was"])
async def test_the_time_that_a_clock_that_was_ahead_has_stamped_comes(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, keeps: bool, changes: bool
) -> None:
    """Two readings were refused, twenty minutes too early. When that time comes, nobody listens.

    What was refused is not read back when its time has come. A door that is shut between
    those two times, by a clock that is right, is another matter.
    """
    ahead = timedelta(minutes=20)
    wrong = {"by": ahead}
    by_its_clock(account, wrong)
    begin = dt_util.utcnow() + ahead
    freezer.move_to(begin)
    for state in ("off", "on"):
        if keeps:
            recorder.record(DOOR, state, dt_util.utcnow())
        hass.states.async_set(DOOR, state)
        await hass.async_block_till_done()
        await pass_time(hass, freezer, 120)
    freezer.move_to(dt_util.utcnow() - ahead)
    wrong["by"] = timedelta(0)
    await later(hass, ahead.total_seconds() + 61)
    hass.states.async_set(POWER, "11")
    await drain(hass, freezer, 3)
    held = seen_open.runtime_data.forwarder
    assert [value for value, _ in of(account, DOOR)] == [1.0, 1.0] and not held._left_behind

    freezer.move_to(begin + timedelta(seconds=30))
    await hass.config_entries.async_set_disabled_by(seen_open.entry_id, ConfigEntryDisabler.USER)
    freezer.tick(timedelta(seconds=30))
    at = await goes_shut(hass, recorder if keeps else None) if changes else 0
    freezer.tick(timedelta(minutes=5))
    await hass.config_entries.async_set_disabled_by(seen_open.entry_id, None)
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[2:] == ([(0.0, at)] if changes else [])


@pytest.mark.parametrize("why", ["refused", "the clock is ahead"])
async def test_a_day_in_which_nothing_is_taken_is_not_a_reading_dropped_for_each_entity_and_quarter(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, why: str
) -> None:
    freezer.move_to(T0)
    doors = [f"binary_sensor.door_{number}" for number in range(30)]
    for door in doors:
        stood(hass, door, "on", timedelta(minutes=5))
    made = await chosen(*doors, min_interval=0)
    await pass_time(hass, freezer, 5)
    assert len(account.stored) == 30

    wrong = {"by": timedelta(hours=2)}
    if why == "refused":
        closed(account, FORBIDDEN)
    else:
        by_its_clock(account, wrong)
        freezer.tick(wrong["by"])
    for door in doors:
        hass.states.async_set(door, "off")
        recorder.record(door, "off", dt_util.utcnow())
    await hass.async_block_till_done()
    await pass_time(hass, freezer, 5)
    stats = made.runtime_data.forwarder.stats
    asked, dropped = account.requests, stats.dropped_quota + stats.dropped_ahead
    assert dropped == 30
    for _ in range(24 * 12):
        await pass_time(hass, freezer, 300)
    assert 90 <= account.requests - asked <= 97, "whether it is over is asked with every reading of the numbers"
    assert stats.dropped_quota + stats.dropped_ahead - dropped == account.requests - asked

    if why == "refused":
        account.before = None
    else:
        freezer.move_to(dt_util.utcnow() - wrong["by"])
        wrong["by"] = timedelta(0)
    for _ in range(40):
        await pass_time(hass, freezer, 300)
    assert all([value for value, _ in of(account, door)] == [1.0, 0.0] for door in doors)


@kept
async def test_a_reload_does_not_ask_again_whether_the_clock_is_right(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, keeps: bool
) -> None:
    tried: list[str] = []

    async def ahead(body: str) -> WriteResult:
        lines = body.splitlines()
        tried.extend(line for line in lines if "entity_id=back_door" in line)
        by_now = int(dt_util.utcnow().timestamp()) - 3600
        return WriteResult(
            WriteOutcome.ALL_AHEAD, refused_ahead=len(lines), ahead_after=by_now
        )

    account.before = ahead
    await goes_shut(hass, recorder if keeps else None)
    await pass_time(hass, freezer, 5)
    for _ in range(3):
        assert await hass.config_entries.async_unload(seen_open.entry_id)
        freezer.tick(timedelta(seconds=30))
        assert await hass.config_entries.async_setup(seen_open.entry_id)
        await pass_time(hass, freezer, 5)
    assert len(tried) == 1


# --------------------------------------------------------------------------
# A production line that is made afterwards
# --------------------------------------------------------------------------


@pytest.mark.parametrize("reloaded", ["not at all", "before", "after"])
async def test_a_line_goes_by_one_whose_reading_was_refused_before(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, reloaded: str
) -> None:
    """The account is let in again, and nothing else changes: its tag stands at the older state.

    It is told with the time it was shut, not with the time it is told.
    """
    if reloaded == "before":
        assert await hass.config_entries.async_reload(seen_open.entry_id)
        await pass_time(hass, freezer, 5)
    closed(account, FORBIDDEN)
    at = await goes_shut(hass, recorder)
    for _ in range(30):
        await pass_time(hass, freezer, 20)
    account.before = None
    account.line = {DOOR}
    if reloaded == "after":
        assert await hass.config_entries.async_reload(seen_open.entry_id)
    for _ in range(31):
        await pass_time(hass, freezer, 60)
    assert of(account, DOOR)[1:] == [(0.0, at)]


async def test_a_line_goes_by_one_a_clock_that_was_a_little_ahead_had_stamped(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer
) -> None:
    """Five minutes ahead is taken, and its tag stands at that. What is told behind it does not show."""
    ahead = timedelta(minutes=5)
    freezer.tick(ahead)
    for state in ("off", "on"):
        hass.states.async_set(DOOR, state)
        recorder.record(DOOR, state, dt_util.utcnow())
        await hass.async_block_till_done()
        await pass_time(hass, freezer, 20)
    freezer.move_to(dt_util.utcnow() - ahead)
    await later(hass, ahead.total_seconds() + 61)
    assert [value for value, _ in of(account, DOOR)] == [1.0, 0.0, 1.0]
    closed(account, FORBIDDEN)
    await goes_shut(hass, recorder)
    for _ in range(30):
        await pass_time(hass, freezer, 20)
    account.before = None
    account.line = {DOOR}
    assert await hass.config_entries.async_reload(seen_open.entry_id)
    for _ in range(31):
        await pass_time(hass, freezer, 60)
    assert account.shown(DOOR) == 0.0 and len(of(account, DOOR)) == 4


# --------------------------------------------------------------------------
# More in the file than the buffer holds
# --------------------------------------------------------------------------


@kept
async def test_shut_and_its_batch_is_saved_on_top_of_a_full_buffer(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, monkeypatch, keeps: bool
) -> None:
    monkeypatch.setattr(forwarder_module, "INFLIGHT_WAIT_SECONDS", -1)
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)

    async def never(_body: str) -> None:
        await asyncio.Event().wait()

    account.before = never
    at = await goes_shut(hass, recorder if keeps else None)
    freezer.tick(timedelta(seconds=2))
    async_fire_time_changed(hass, dt_util.utcnow())
    await spin(20)
    for value in range(11, 15):
        await put(hass, recorder, freezer, POWER, value, 1)
    held = seen_open.runtime_data.forwarder
    assert ([item.entity_id for item in held._inflight], len(held._queue)) == ([DOOR], 4)
    assert await hass.config_entries.async_unload(seen_open.entry_id)

    account.before = None
    freezer.tick(timedelta(seconds=300))
    assert await hass.config_entries.async_setup(seen_open.entry_id)
    await all_is_well(hass, account, freezer)
    assert of(account, DOOR)[1:] == [(0.0, at)]


# --------------------------------------------------------------------------
# The history import
# --------------------------------------------------------------------------


async def test_the_import_does_not_bring_the_state_that_makes_up_for_it_too(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch
) -> None:
    """An account that was refused from its first reading on has no live one that stops the import."""

    async def nothing(_hass, _ids) -> dict:
        return {}

    monkeypatch.setattr("custom_components.tag_historian.statistics.async_metadata", nothing)
    freezer.move_to(T0)
    now = dt_util.utcnow()
    for days in (6, 5, 4):
        recorder.record(PRODUCT, str(days), now - timedelta(days=days))
    at = stood(hass, PRODUCT, 33, timedelta(days=3))
    recorder.record(PRODUCT, "33", datetime.fromtimestamp(at, UTC))
    stood(hass, POWER, 10, timedelta(minutes=1))
    closed(account, FORBIDDEN)
    made = await chosen(PRODUCT, POWER, min_interval=0)
    await pass_time(hass, freezer, 5)
    account.before = None  # the address is confirmed now, and the import started

    client = ImportClient()
    importer = make_importer(hass, made, client)
    importer._boundary = made.runtime_data.forwarder.history_boundary
    await importer.async_start([PRODUCT], None)
    await importer._task
    await all_is_well(hass, account, freezer)
    assert [value for _, _, value in client.sent] == [6.0, 5.0, 4.0]
    assert of(account, PRODUCT) == [(33.0, int(at))]
