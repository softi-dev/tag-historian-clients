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
* there is more in the file than the buffer holds.

The state it is in is sent then, once. And not where Tag Historian has it.
"""

# ruff: noqa: F811
from __future__ import annotations

import asyncio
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

from .test_importer import ImportClient, make_importer
from .test_no_loss import put, spin
from .test_persistence import DOOR, POWER, T0, recorder  # noqa: F401 - the fixture is used by name
from .test_present_state import (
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
ERROR = WriteResult(WriteOutcome.SERVER_ERROR, message="internal error")
kept = pytest.mark.parametrize("keeps", [True, False], ids=["recorded", "left out"])


@pytest.fixture
async def seen_open(hass: HomeAssistant, account: Account, chosen, freezer) -> MockConfigEntry:
    """Tag Historian has the door open."""
    freezer.move_to(T0)
    stood(hass, DOOR, "on", timedelta(minutes=5))
    stood(hass, POWER, 10, timedelta(minutes=1))
    made = await chosen(DOOR, POWER, min_interval=0)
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
        await choose(POWER)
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
        await choose(DOOR, POWER)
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
    assert seen_open.runtime_data.forwarder.stats.gaps_not_read == 2, "it is given up"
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


# --------------------------------------------------------------------------
# A write without an answer
# --------------------------------------------------------------------------


async def test_shut_and_nobody_can_say_whether_that_was_stored(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer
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


@pytest.mark.parametrize("quiet", [False, True], ids=["others change", "nothing else does"])
@pytest.mark.parametrize("ahead", [timedelta(minutes=11), timedelta(hours=2)], ids=str)
async def test_shut_by_a_clock_that_was_ahead(
    hass: HomeAssistant, account: Account, seen_open, recorder, freezer, ahead, quiet: bool
) -> None:
    """It goes when the clock is right, and with the time it is: the other one has not been."""
    wrong = {"by": ahead}
    tried: list[int] = []

    async def by_its_clock(body: str) -> WriteResult | None:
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

    account.before = by_its_clock
    freezer.tick(ahead)
    await goes_shut(hass, recorder)
    await pass_time(hass, freezer, 5)
    for value in range(20, 30):
        hass.states.async_set(POWER, str(value))
        await hass.async_block_till_done()
        await pass_time(hass, freezer, 20)
    assert seen_open.runtime_data.forwarder.stats.dropped_ahead == 11
    assert len(tried) == 1, "not over and over while the clock is wrong"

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
