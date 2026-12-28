"""The mark that a device is gone, for the tags a production line goes by (loss.py).

A device that has lost its power sends nothing, and neither does one that stands
still. Since Home Assistant says every minute that what it has not sent is as it
was, the first of them would run for as long as nobody noticed. So it is marked:
its last value, the time it was lost, and a status that says so.

What the tests here ask: is it marked, once, and with the right time; is nothing
marked that is not lost - a device that comes and goes, a meter, one that was
renamed, a house that is starting; is it said at once when it is back, also when
it is back as it was; and is the order right, whatever comes between: an outage,
a restart, a crash, an answer that is no. The stand-in keeps a tag as Tag
Historian does (``Account.shown``), so a mark that came after the reading that
undoes it would show.
"""

# ruff: noqa: F811
from __future__ import annotations

import asyncio
import copy
import math
import os
import random
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
from homeassistant.config_entries import SOURCE_REAUTH
from homeassistant.core import (
    CoreState,
    Event,
    EventStateChangedData,
    HomeAssistant,
    callback,
)
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.event import async_track_state_change_event
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import async_get_stats
from custom_components.tag_historian import forwarder as forwarder_module
from custom_components.tag_historian.api import (
    AliveAnswer,
    LastReading,
    LostReading,
    TagHistorianAllowanceError,
    TagHistorianAnsweredError,
    TagHistorianAuthError,
    TagHistorianBusyError,
    TagHistorianConnectionError,
    TagHistorianNoTagError,
    TagHistorianUnansweredError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import CONF_ENTITIES, CONF_SEND_AS, DOMAIN
from custom_components.tag_historian.line_protocol import state_to_value
from custom_components.tag_historian.loss import LossWatch
from custom_components.tag_historian.sign_of_life import SignOfLife

from .test_no_loss import drain, kill, missed, spin
from .test_persistence import (  # noqa: F401 - the fixtures are used by name
    KEY,
    T0,
    _saved,
    entry,
    recorder,
    started,
)
from .test_present_state import (  # noqa: F401 - the fixtures are used by name
    LOST,
    Account,
    account,
    chosen,
    pass_time,
    stood,
)
from .test_sign_of_life import (  # noqa: F401 - the fixture is used by name
    BOTTLES,
    HALL,
    LINE,
    RUNNING,
    SPEED,
    change,
    line,
    minutes,
    second,
    stand,
    why_not,
)

SENT = "sensor.tag_historian_readings_sent"


async def lose(hass: HomeAssistant, entity_id: str, how: str | None = "unavailable") -> int:
    """The entity has no state from now on - or is gone, for None. The time a mark of it has."""
    if how is None:
        hass.states.async_remove(entity_id)
    else:
        state = hass.states.get(entity_id)
        hass.states.async_set(entity_id, how, state.attributes if state else None)
    await spin(3)
    now = dt_util.utcnow().timestamp()
    return int(now) + (now % 1 > 0)


async def wait(hass: HomeAssistant, freezer, seconds: int) -> None:
    """Time goes by, ten seconds at a time, and what came of it runs to its end."""
    for _ in range(seconds // 10):
        await pass_time(hass, freezer, 10)
    for left in (seconds % 10, 0, 0):
        await pass_time(hass, freezer, left)


async def talk(hass: HomeAssistant, freezer, seconds: int) -> None:
    """Time goes by in a house that talks. The sign that it is there does not come by to look."""
    for _ in range(seconds // 20):
        await change(hass, HALL, float(hass.states.get(HALL).state) + 0.1)
        await wait(hass, freezer, 20)


async def put_back(hass: HomeAssistant, freezer, by: timedelta) -> None:
    """The clock was fast, and is put right. Timers go by another one, which nobody puts back."""
    freezer.move_to(dt_util.utcnow() - by)
    async_fire_time_changed(hass, dt_util.utcnow() + by + timedelta(seconds=61))
    await hass.async_block_till_done(wait_background_tasks=True)


async def off(hass: HomeAssistant, made: MockConfigEntry) -> None:
    """Home Assistant stops, cleanly."""
    assert await hass.config_entries.async_unload(made.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)


async def crash(hass: HomeAssistant, made: MockConfigEntry, hass_storage) -> None:
    """Home Assistant is gone: the file stays as it was last written."""
    key = f"tag_historian.{made.entry_id}.forwarder"
    disk = copy.deepcopy(hass_storage[key])
    await off(hass, made)
    hass_storage[key] = disk


async def on(hass: HomeAssistant, made: MockConfigEntry, freezer, takes: int = 0) -> None:
    """Home Assistant starts, and has started so many seconds later. Another run: it remembers nothing."""
    hass.data.pop(f"{DOMAIN}_run", None)
    if takes:
        hass.set_state(CoreState.starting)
    assert await hass.config_entries.async_setup(made.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    if takes:
        await wait(hass, freezer, takes)
        hass.set_state(CoreState.running)
        hass.bus.async_fire("homeassistant_started")
        await hass.async_block_till_done(wait_background_tasks=True)


def told_as_lost(hass: HomeAssistant) -> list[str]:
    return async_get_stats(hass, "test_entry").told_as_lost


# --------------------------------------------------------------------------
# Gone for five minutes
# --------------------------------------------------------------------------


@pytest.mark.parametrize("how", ["unavailable", "unknown", None], ids=str)
async def test_one_that_is_gone_for_five_minutes_is_marked_and_only_once(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, how: str | None
) -> None:
    await change(hass, SPEED, 12.5)
    await wait(hass, freezer, 60)
    freezer.tick(timedelta(milliseconds=400))
    gone = await lose(hass, SPEED, how)
    await wait(hass, freezer, 299)
    assert account.marks == []
    assert told_as_lost(hass) == []

    await wait(hass, freezer, 4)
    assert account.marks == [(SPEED, 12.5, gone)]
    assert account.shown(SPEED) == LOST
    assert told_as_lost(hass) == [SPEED]

    account.signs.clear()
    await minutes(hass, freezer, 60)
    assert len(account.marks) == 1
    assert len(account.signs) >= 59, "what it has no contact with has been told: it is there"


@pytest.mark.parametrize(
    "now",
    [
        T0,
        datetime(2026, 10, 25, 0, 57, tzinfo=UTC),  # summer time ends in Europe while it is away
        datetime(2026, 12, 31, 23, 57, tzinfo=UTC),
        datetime(2028, 2, 29, 23, 57, tzinfo=UTC),
    ],
    ids=lambda now: f"{now:%Y-%m-%d}",
)
async def test_whatever_the_date_the_mark_has_the_time_it_was_lost(
    hass: HomeAssistant, account: Account, chosen, freezer, now: datetime
) -> None:
    freezer.move_to(now)
    account.line = {RUNNING}
    stand(hass)
    await chosen(*LINE)
    await wait(hass, freezer, 60)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    assert account.marks == [(RUNNING, 0.0, gone)]
    assert gone == int(now.timestamp()) + 60

    await change(hass, RUNNING, "on")
    back = second()
    await wait(hass, freezer, 3)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (1.0, back)]


async def test_it_says_the_last_value_that_was_sent_and_in_what_unit(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    rows: list[LostReading] = []

    async def note(readings: list[LostReading]) -> None:
        rows.extend(readings)

    account.before_a_mark = note
    await change(hass, SPEED, 12.5)
    await wait(hass, freezer, 20)
    speed, running = await lose(hass, SPEED), await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    assert rows == [
        LostReading(SPEED, speed, 12.5, "m/min"),
        LostReading(RUNNING, running, 0.0, None),
    ]


async def test_one_the_interval_held_back_goes_before_it(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """Reported a moment before the device was gone, and still waiting for the hour to be up."""
    freezer.move_to(T0)
    account.line = {SPEED}
    stand(hass)
    await chosen(*LINE, min_interval=3600)
    await wait(hass, freezer, 5)
    await change(hass, SPEED, 7)
    await wait(hass, freezer, 5)
    held = second()
    await change(hass, SPEED, 8)
    await wait(hass, freezer, 5)
    gone = await lose(hass, SPEED)
    await wait(hass, freezer, 310)
    assert account.story(SPEED)[-2:] == [(8.0, held), (LOST, gone)]
    assert account.marks == [(SPEED, 8.0, gone)]


async def test_lost_in_the_second_it_was_heard_last_it_is_lost_in_the_next(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """To the second is what a reading's time is: in the same one, neither would be the newer."""
    await wait(hass, freezer, 20)
    await change(hass, RUNNING, "on")
    heard = second()
    await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    assert account.story(RUNNING)[-2:] == [(1.0, heard), (LOST, heard + 1)]


async def test_the_diagnostic_sensor_names_those_that_are_lost(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    changes: list[list[str]] = []

    @callback
    def note(event: Event[EventStateChangedData]) -> None:
        old, new = event.data["old_state"], event.data["new_state"]
        if old.attributes["told_as_lost"] != new.attributes["told_as_lost"]:
            changes.append(new.attributes["told_as_lost"])

    async def named() -> list[str]:
        await minutes(hass, freezer, 2)
        return hass.states.get(SENT).attributes["told_as_lost"]

    assert await named() == []
    async_track_state_change_event(hass, SENT, note)
    await lose(hass, SPEED)
    await lose(hass, RUNNING)
    await minutes(hass, freezer, 6)
    assert await named() == [RUNNING, SPEED]
    await change(hass, SPEED, 3)
    assert await named() == [RUNNING]
    await change(hass, RUNNING, "off")
    assert await named() == []
    assert changes == [[RUNNING, SPEED], [RUNNING], []], "an automation can go by it"


async def test_in_a_house_that_talks_each_is_marked_when_its_own_time_is_up(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await talk(hass, freezer, 60)
    speed = await lose(hass, SPEED)
    await talk(hass, freezer, 240)
    running = await lose(hass, RUNNING)
    await talk(hass, freezer, 80)
    assert account.marks == [(SPEED, 0.0, speed)]
    await talk(hass, freezer, 240)
    assert account.marks == [(SPEED, 0.0, speed), (RUNNING, 0.0, running)]
    assert account.signs == []


async def test_it_is_no_reading_in_the_counters_here(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    before = _saved(hass_storage)["acked"]
    await lose(hass, RUNNING)
    await minutes(hass, freezer, 10)
    assert len(account.marks) == 1
    stats = async_get_stats(hass, line.entry_id)
    assert (stats.sent, stats.queued, stats.dropped_quota) == (4, 0, 0)
    assert _saved(hass_storage)["acked"] == before


async def test_who_sends_a_mark_is_there_and_need_not_say_so_for_a_minute(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await wait(hass, freezer, 30)
    await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    assert len(account.marks) == 1
    account.signs.clear()
    await wait(hass, freezer, 50)
    assert account.signs == []
    await wait(hass, freezer, 20)
    assert len(account.signs) == 1


async def test_a_broker_that_goes_takes_all_of_them_with_it_and_they_are_marked_together(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    many = [f"sensor.press_{number}" for number in range(300)]
    account.line = set(many)
    for entity_id in many:
        stood(hass, entity_id, 1, timedelta(hours=1))
    await chosen(*many)
    await wait(hass, freezer, 60)
    for entity_id in many:
        freezer.tick(timedelta(milliseconds=3))
        hass.states.async_set(entity_id, "unavailable")
    await spin()
    await wait(hass, freezer, 310)
    assert sorted({tag for tag, _, _ in account.marks}) == sorted(many)
    assert account.mark_requests == [300]


# --------------------------------------------------------------------------
# What is not marked
# --------------------------------------------------------------------------


async def test_not_one_no_line_goes_by_nor_a_meter_nor_a_counter_nor_one_never_heard(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """What a meter stands at is as true while nobody can read it."""
    freezer.move_to(T0)
    energy, pieces, never = "sensor.energy", "counter.pieces", "sensor.never_heard"
    stand(hass)
    stood(hass, energy, 812.5, timedelta(hours=1), state_class="total", unit_of_measurement="kWh")
    stood(hass, pieces, 7, timedelta(hours=1))
    stood(hass, never, "unavailable", timedelta(hours=1))
    account.line = {RUNNING, BOTTLES, energy, pieces, never}
    await chosen(*LINE, energy, pieces, never)
    await wait(hass, freezer, 60)
    for entity_id in (HALL, BOTTLES, energy, pieces):
        await lose(hass, entity_id)
    await minutes(hass, freezer, 30)
    assert account.marks == []
    assert len(account.signs) > 25


async def test_one_that_comes_and_goes_every_two_minutes_is_left_alone(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    for _ in range(15):
        await lose(hass, RUNNING)
        await wait(hass, freezer, 120)
        await change(hass, RUNNING, "off")
        await wait(hass, freezer, 120)
    assert account.marks == []


async def test_one_that_is_unavailable_and_then_unknown_is_lost_since_the_first_of_them(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """As over a broker that comes back before the device does."""
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 200)
    await lose(hass, RUNNING, "unknown")
    await wait(hass, freezer, 110)
    assert account.marks == [(RUNNING, 0.0, gone)]


async def test_where_there_is_no_line_nothing_is_marked_and_nothing_is_saved_of_it(
    hass: HomeAssistant, account: Account, chosen, freezer, hass_storage
) -> None:
    freezer.move_to(T0)
    stand(hass)
    made = await chosen(*LINE)
    await wait(hass, freezer, 10)
    for entity_id in LINE:
        await lose(hass, entity_id)
    await minutes(hass, freezer, 30)
    assert account.marks == []
    await off(hass, made)
    saved = _saved(hass_storage)["loss"]
    assert saved.keys() == {"tags", "last", "told", "unsaid", "marked", "marks"}
    assert not any(saved.values())


async def test_a_tag_historian_that_does_not_know_the_sign_gets_no_mark(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    async def not_found(_at: datetime) -> None:
        return None

    line.runtime_data.client.async_say_alive.side_effect = not_found
    await minutes(hass, freezer, 2)
    await lose(hass, RUNNING)
    await minutes(hass, freezer, 30)
    assert account.marks == []


# --------------------------------------------------------------------------
# Back again
# --------------------------------------------------------------------------


@pytest.mark.parametrize("interval", [10, 7200])
async def test_back_as_it_was_it_is_said_at_once_whatever_the_interval(
    hass: HomeAssistant, account: Account, chosen, freezer, interval: int
) -> None:
    freezer.move_to(T0)
    account.line = {RUNNING}
    stand(hass)
    await chosen(*LINE, min_interval=interval)
    await wait(hass, freezer, 60)
    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    assert account.shown(RUNNING) == LOST

    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 3)
    assert account.story(RUNNING)[-1] == (0.0, back)
    assert account.shown(RUNNING) == 0.0
    assert told_as_lost(hass) == []

    # And from then on the interval is what it was.
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 5)
    assert account.story(RUNNING)[-1] == (0.0, back)
    await wait(hass, freezer, interval + 10)
    assert account.story(RUNNING)[-1] == (1.0, back + 3)


async def test_back_and_on_its_way_it_is_not_said_a_second_time(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    answered = asyncio.Event()

    async def after_a_while(_body: str) -> None:
        await answered.wait()

    account.before = after_a_while
    await change(hass, RUNNING, "off")
    back = second()
    for _ in range(3):
        freezer.tick(timedelta(seconds=61))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin(50)
    answered.set()
    await wait(hass, freezer, 130)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (0.0, back)]


async def test_back_in_a_batch_that_was_cut_off_it_is_not_said_a_second_time(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """It was stored. That it was, Tag Historian says when it is asked."""

    async def cut(body: str) -> None:
        account.stored.extend(body.splitlines())
        raise TagHistorianUnansweredError("cut off")

    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    account.before = cut
    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 3)
    account.before = None
    await wait(hass, freezer, 200)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (0.0, back)]
    assert told_as_lost(hass) == []


async def test_back_in_a_batch_that_was_taken_in_part_it_is_not_said_a_second_time(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """The plan is full, and there is one more entity than it has tags."""
    freezer.move_to(T0)
    account.line, account.limit = {RUNNING}, len(LINE)
    stand(hass)
    await chosen(*LINE)
    entry_ = hass.config_entries.async_entries(DOMAIN)[0]
    hass.config_entries.async_update_entry(
        entry_, options={**entry_.options, CONF_ENTITIES: [*LINE, "sensor.one_more"]}
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    await wait(hass, freezer, 60)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    refused = account.refusals
    await change(hass, RUNNING, "off")
    back = second()
    hass.states.async_set("sensor.one_more", "7")
    await wait(hass, freezer, 130)
    assert account.refusals == refused + 1
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (0.0, back)]
    assert told_as_lost(hass) == []


async def test_back_and_ahead_of_its_clock_it_is_said_until_it_is_taken(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """What is refused for that is let go of, and nothing changes any more."""

    async def ahead(body: str) -> WriteResult | None:
        latest, rows = second() - 200, body.splitlines()
        if all(int(row.rsplit(" ", 1)[1]) <= latest for row in rows):
            return None
        return WriteResult(WriteOutcome.ALL_AHEAD, refused_ahead=len(rows), ahead_after=latest)

    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    account.before = ahead
    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 130)
    assert account.shown(RUNNING) == LOST
    assert told_as_lost(hass) == [RUNNING]
    await wait(hass, freezer, 200)
    assert account.story(RUNNING)[-1] == (0.0, back)
    assert told_as_lost(hass) == []


async def test_back_by_a_clock_that_is_ahead_it_is_said_ever_more_seldom(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    async def ahead(body: str) -> WriteResult:
        rows = body.splitlines()
        return WriteResult(
            WriteOutcome.ALL_AHEAD, refused_ahead=len(rows), ahead_after=second() - 3600
        )

    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    account.before = ahead
    await change(hass, RUNNING, "off")
    asked = account.requests
    await wait(hass, freezer, 4 * 3600)
    assert account.requests - asked <= 22, "one, and then four an hour"


async def test_back_in_a_batch_that_was_let_go_of_it_is_said_again(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Tag Historian could not take it, and will not."""

    async def refuse(body: str) -> WriteResult | None:
        return WriteResult(WriteOutcome.REJECTED) if "=filler_running" in body else None

    gone = await lose(hass, RUNNING)
    await talk(hass, freezer, 500)
    account.before = refuse
    await change(hass, RUNNING, "off")
    back = second()
    await talk(hass, freezer, 20)
    account.before = None
    assert account.shown(RUNNING) == LOST
    await talk(hass, freezer, 80)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (0.0, back)]
    assert account.signs == []


async def test_lost_again_after_it_was_back_it_is_marked_again(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    told = [(0.0, int(T0.timestamp()) - 3600)]
    for _ in range(3):
        told.append((LOST, await lose(hass, RUNNING)))
        await wait(hass, freezer, 400)
        await change(hass, RUNNING, "off")
        told.append((0.0, second()))
        await wait(hass, freezer, 60)
    assert account.story(RUNNING) == told


async def test_back_for_less_than_a_minute_and_lost_again_is_another_loss(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    first = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 15)
    again = await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    assert account.story(RUNNING)[-3:] == [(LOST, first), (0.0, back), (LOST, again)]
    assert account.shown(RUNNING) == LOST


async def test_a_machine_that_slept_through_it_marks_it_when_it_is_back(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """The first it hears is that the device is there again. No timer came before that."""
    gone = await lose(hass, RUNNING)
    freezer.tick(timedelta(minutes=10))
    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 20)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (0.0, back)]
    assert told_as_lost(hass) == []


async def test_back_in_the_moment_the_mark_is_on_its_way_it_comes_after_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    async def meanwhile(_readings: list[LostReading]) -> None:
        await change(hass, RUNNING, "off")

    account.before_a_mark = meanwhile
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 320)
    assert [what for what, _ in account.story(RUNNING)] == [0.0, LOST, 0.0]
    assert account.marks == [(RUNNING, 0.0, gone)]
    assert account.shown(RUNNING) == 0.0


@pytest.mark.parametrize("value", ["off", "on"])
async def test_back_while_nobody_listened_and_with_no_recorder_its_state_goes(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, value: str
) -> None:
    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await off(hass, line)
    freezer.tick(timedelta(seconds=30))
    await change(hass, RUNNING, value)
    back = second()
    freezer.tick(timedelta(seconds=30))
    await on(hass, line, freezer)
    await wait(hass, freezer, 70)
    assert account.story(RUNNING)[-1] == (float(value == "on"), back)
    assert account.shown(RUNNING) == float(value == "on")
    assert told_as_lost(hass) == []


async def test_back_while_nobody_listened_it_is_the_recorder_that_says_so_when_it_can(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, recorder, freezer, monkeypatch
) -> None:
    """That of a small computer takes its time. What it gives is not said a second time."""
    answered = asyncio.Event()

    async def after_a_while(hass: HomeAssistant, entity_id: str, start: datetime, end: datetime):
        await answered.wait()
        return await recorder.read(hass, entity_id, start, end)

    monkeypatch.setattr("custom_components.tag_historian.history.async_recorded_states", after_a_while)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await off(hass, line)
    missed(hass, recorder, freezer, RUNNING, "off")
    back = second()
    freezer.tick(timedelta(seconds=30))
    hass.data.pop(f"{DOMAIN}_run", None)
    assert await hass.config_entries.async_setup(line.entry_id)
    for _ in range(3):
        freezer.tick(timedelta(seconds=61))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin(50)
    assert account.shown(RUNNING) == LOST
    answered.set()
    await wait(hass, freezer, 130)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (0.0, back)]
    assert told_as_lost(hass) == []


# --------------------------------------------------------------------------
# A start, a stop, a crash
# --------------------------------------------------------------------------


@pytest.mark.parametrize("reloaded", [False, True])
async def test_after_a_short_restart_it_has_the_rest_of_its_five_minutes_to_come_back_in(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, reloaded: bool
) -> None:
    """Everything is away for a while. What was before the start is this Home Assistant's own absence.

    A reload in the middle of it begins nothing anew: it is the same Home Assistant.
    """
    await wait(hass, freezer, 60)
    await off(hass, line)
    for entity_id in LINE:
        await lose(hass, entity_id)
    freezer.tick(timedelta(seconds=90))
    await on(hass, line, freezer, takes=60)
    has_started = second()
    await wait(hass, freezer, 60)
    await change(hass, SPEED, 0)  # this one took a minute more
    if reloaded:
        assert await hass.config_entries.async_reload(line.entry_id)
        await hass.async_block_till_done(wait_background_tasks=True)
    await wait(hass, freezer, 80)
    assert account.marks == []
    await wait(hass, freezer, 20)
    assert account.marks == [(RUNNING, 0.0, has_started)]


@pytest.mark.parametrize("how", ["stop", "crash"])
async def test_not_there_when_home_assistant_is_back_after_an_hour_it_is_lost(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage, how: str
) -> None:
    """For longer than five minutes nobody has known anything of it.

    And what is said first is that everything is as it was. A machine that ran an
    hour ago would run again from then on, until its device came and said that it stands.
    What needs a moment to come back has one, and nothing is said until it is over.
    """
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 60)
    if how == "crash":
        await crash(hass, line, hass_storage)
    else:
        await off(hass, line)
    await lose(hass, RUNNING)
    await lose(hass, SPEED)
    freezer.tick(timedelta(hours=1))
    account.signs.clear()
    marked = []

    async def note() -> None:
        marked.append(len(account.marks))

    account.before_a_sign = note
    await on(hass, line, freezer, takes=30)
    has_started = second()
    await wait(hass, freezer, 10)
    await change(hass, SPEED, 0)  # this one took ten seconds more
    await wait(hass, freezer, 15)
    assert (account.marks, account.signs) == ([], [])
    await wait(hass, freezer, 10)
    assert account.marks == [(RUNNING, 1.0, has_started)]
    await wait(hass, freezer, 100)
    assert len(account.marks) == 1
    assert len(marked) >= 2
    assert set(marked) == {1}, "nothing is said of it before that"

    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 3)
    assert account.story(RUNNING)[-2:] == [(LOST, has_started), (0.0, back)]


@pytest.mark.parametrize("how", ["stop", "crash"])
async def test_a_restart_does_not_mark_it_again_and_back_after_it_goes_at_once(
    hass: HomeAssistant, account: Account, chosen, freezer, hass_storage, how: str
) -> None:
    freezer.move_to(T0)
    account.line = {RUNNING}
    stand(hass)
    made = await chosen(*LINE, min_interval=3600)
    await wait(hass, freezer, 60)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    for _ in range(2):
        if how == "crash":
            await crash(hass, made, hass_storage)
        else:
            await off(hass, made)
        freezer.tick(timedelta(seconds=60))
        await on(hass, made, freezer, takes=60)
        assert told_as_lost(hass) == [RUNNING]
        await wait(hass, freezer, 700)
    assert account.marks == [(RUNNING, 0.0, gone)]

    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 3)
    assert account.story(RUNNING)[-1] == (0.0, back)


async def test_a_reload_does_not_start_the_five_minutes_anew(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Home Assistant has run all the time. It was its options that were changed."""
    await wait(hass, freezer, 60)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 200)
    assert await hass.config_entries.async_reload(line.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    await wait(hass, freezer, 110)
    assert account.marks == [(RUNNING, 0.0, gone)]


@pytest.mark.parametrize("reached", [False, True])
async def test_a_stop_tries_the_mark_that_waits_once(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, reached: bool
) -> None:
    account.down = True
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    account.down = not reached
    mark_lost = line.runtime_data.client.async_mark_lost
    tried = mark_lost.await_count
    await off(hass, line)
    assert mark_lost.await_count == tried + 1
    assert account.marks == ([(RUNNING, 0.0, gone)] if reached else [])


async def test_an_entry_that_is_gone_looks_after_nothing(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await lose(hass, RUNNING)
    await wait(hass, freezer, 60)
    await off(hass, line)
    with patch.object(LossWatch, "look") as looked:
        await minutes(hass, freezer, 20)
    looked.assert_not_called()
    assert account.marks == []


@pytest.mark.parametrize("how", ["stop", "crash"])
async def test_a_mark_that_waits_outlives_the_run_that_made_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage, how: str
) -> None:
    account.down = True
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    if how == "crash":
        await crash(hass, line, hass_storage)
    else:
        await off(hass, line)
    freezer.tick(timedelta(seconds=60))
    await on(hass, line, freezer, takes=60)
    await wait(hass, freezer, 60)
    assert account.marks == []
    account.down = False
    await wait(hass, freezer, 400)  # a start that did not reach it asks less and less often
    assert account.marks == [(RUNNING, 0.0, gone)]
    await wait(hass, freezer, 900)
    assert len(account.marks) == 1


async def select(hass: HomeAssistant, made: MockConfigEntry, *entities: str) -> None:
    """The user changes the selection, which reloads the entry."""
    hass.config_entries.async_update_entry(
        made, options={**made.options, CONF_ENTITIES: list(entities)}
    )
    await hass.async_block_till_done(wait_background_tasks=True)


async def test_the_mark_of_one_that_is_not_selected_any_more_goes_all_the_same(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    account.down = True
    running = await lose(hass, RUNNING)
    speed = await lose(hass, SPEED)
    await wait(hass, freezer, 400)
    await select(hass, line, SPEED, BOTTLES, HALL)
    account.down = False
    await wait(hass, freezer, 900)
    assert sorted(account.marks) == [(RUNNING, 0.0, running), (SPEED, 0.0, speed)]
    assert told_as_lost(hass) == [RUNNING, SPEED]


@pytest.mark.parametrize("how", ["reload", "stop", "crash"])
async def test_one_that_is_taken_out_of_the_selection_is_lost_to_the_line_that_goes_by_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage, how: str
) -> None:
    """Nobody says any more what it does. Its machine would run for as long as Home Assistant is there."""
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 60)
    await select(hass, line, SPEED, BOTTLES)
    left = second()
    await wait(hass, freezer, 290)
    assert account.marks == []
    await wait(hass, freezer, 20)
    assert account.marks == [(RUNNING, 1.0, left)], "and not the hall, which no line goes by"
    assert told_as_lost(hass) == [RUNNING]

    # Once, whatever happens then.
    await wait(hass, freezer, 60)
    if how == "reload":
        assert await hass.config_entries.async_reload(line.entry_id)
        await hass.async_block_till_done(wait_background_tasks=True)
    else:
        await (off(hass, line) if how == "stop" else crash(hass, line, hass_storage))
        freezer.tick(timedelta(hours=1))
        await on(hass, line, freezer, takes=30)
    account.signs.clear()
    await minutes(hass, freezer, 30)
    assert len(account.marks) == 1
    assert len(account.signs) >= 29

    # And chosen again it is there again, though it is as it was all the time.
    await select(hass, line, *LINE)
    await wait(hass, freezer, 70)
    assert account.shown(RUNNING) == 1.0
    assert told_as_lost(hass) == []


async def test_taken_out_before_it_could_be_said_that_it_is_back_it_is_marked_again(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Tag Historian has it as lost, and will be told otherwise. Asked before that, its answer is an old one."""
    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    assert told_as_lost(hass) == [RUNNING]

    async def busy(_body: str) -> WriteResult:
        return WriteResult(WriteOutcome.UNAVAILABLE, retry_after=5)

    account.before = busy
    await change(hass, RUNNING, "on")
    back = second()
    await off(hass, line)
    hass.config_entries.async_update_entry(
        line, options={**line.options, CONF_ENTITIES: [SPEED, BOTTLES, HALL]}
    )
    freezer.tick(timedelta(hours=1))
    await on(hass, line, freezer)
    await wait(hass, freezer, 90)
    account.before = None
    await wait(hass, freezer, 200)
    assert account.story(RUNNING)[-2] == (1.0, back)
    assert account.shown(RUNNING) == LOST


async def test_chosen_again_after_a_change_in_the_second_of_its_mark_its_state_goes_once(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """It says that it is back with a time the mark has as well: that is not said over and over."""
    freezer.tick(timedelta(milliseconds=200))
    hass.config_entries.async_update_entry(
        line, options={**line.options, CONF_ENTITIES: [SPEED, BOTTLES, HALL]}
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    freezer.tick(timedelta(milliseconds=900))
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 400)
    assert account.shown(RUNNING) == LOST
    hass.config_entries.async_update_entry(line, options={**line.options, CONF_ENTITIES: [*LINE]})
    await hass.async_block_till_done(wait_background_tasks=True)
    account.settle()
    await wait(hass, freezer, 1200)
    assert account.shown(RUNNING) == 1.0
    assert len([row for row in account.fresh if row[0] == RUNNING]) <= 2


@pytest.mark.parametrize("goes_by_it", [True, False])
async def test_back_and_not_sent_yet_a_reload_does_not_send_it_twice(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, goes_by_it: bool
) -> None:
    """Also when no line goes by it any more: that is no longer kept of it then."""
    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    assert account.shown(RUNNING) == LOST
    if not goes_by_it:
        account.line = {SPEED, HALL}
        await wait(hass, freezer, 60)
    account.settle()
    account.down = True
    await change(hass, RUNNING, "off")
    back = second()
    for selection in ([*LINE], [RUNNING, SPEED, HALL], [RUNNING, SPEED]):
        await select(hass, line, *selection)
        await wait(hass, freezer, 40)
    account.down = False
    await minutes(hass, freezer, 20)
    assert [row for row in account.fresh if row[0] == RUNNING] == [(RUNNING, 0.0, back)]


async def test_what_waits_to_be_sent_is_not_put_in_line_again(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Whatever made somebody think that nothing says so: after another name, that can be."""
    await wait(hass, freezer, 60)
    account.settle()
    account.down = True
    await change(hass, RUNNING, "on")
    at = second()
    await wait(hass, freezer, 5)
    forwarder = line.runtime_data.forwarder
    assert forwarder.send_present(RUNNING, after=at - 30) is False
    account.down = False
    await wait(hass, freezer, 60)
    assert account.fresh == [(RUNNING, 1.0, at)]


@pytest.mark.parametrize("recorded", [True, False])
@pytest.mark.parametrize("changed", [True, False])
@pytest.mark.parametrize("connected", [True, False])
async def test_chosen_again_it_says_once_what_it_has_become_meanwhile(
    hass: HomeAssistant,
    account: Account,
    line: MockConfigEntry,
    recorder,
    freezer,
    monkeypatch,
    connected: bool,
    changed: bool,
    recorded: bool,
) -> None:
    """Whether the recorder can say so or not, and also when the connection comes later."""
    if not recorded:
        monkeypatch.setattr(
            "custom_components.tag_historian.history.recorder_ready", lambda hass: False
        )
    await select(hass, line, SPEED, BOTTLES, HALL)
    await wait(hass, freezer, 60)
    if changed:
        recorder.record(RUNNING, "on", dt_util.utcnow())
        await change(hass, RUNNING, "on")
        became = second()
        await wait(hass, freezer, 60)
    account.down = not connected
    await select(hass, line, *LINE)
    await wait(hass, freezer, 400)
    await select(hass, line, RUNNING, SPEED)
    await wait(hass, freezer, 400)
    account.down = False
    await minutes(hass, freezer, 20)
    fresh = [row for row in account.fresh if row[0] == RUNNING]
    assert fresh == ([(RUNNING, 1.0, became)] if changed else [])


async def test_taken_out_of_the_selection_and_chosen_again_nothing_has_happened(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await select(hass, line, SPEED, BOTTLES)
    await wait(hass, freezer, 240)
    await select(hass, line, *LINE)
    account.settle()
    await wait(hass, freezer, 900)
    assert (account.marks, account.fresh) == ([], [])


async def test_a_line_that_comes_to_go_by_one_that_is_not_selected_any_more_is_told(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Its tag is there to choose from, and stands at what it was last."""
    await select(hass, line, RUNNING, SPEED)
    left = second()
    await minutes(hass, freezer, 30)
    assert account.marks == []
    account.line = {RUNNING, HALL}
    await minutes(hass, freezer, 3)
    assert account.marks == [(HALL, 19.4, left)]


async def test_what_somebody_else_sends_now_is_not_lost_because_it_is_not_sent_here(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """The Home Assistant the machine is connected to now, say, for the same account."""
    await wait(hass, freezer, 60)
    await select(hass, line, SPEED, BOTTLES, HALL)
    await wait(hass, freezer, 120)
    account.stored.append(
        f"state,domain=binary_sensor,entity_id=filler_running value=1 {second()}"
    )
    await minutes(hass, freezer, 30)
    assert account.marks == []
    assert len(account.signs) >= 29


async def test_a_tag_that_was_renamed_for_another_entity_is_not_lost_with_the_one_before(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Tag Historian names it by both names, and would put a mark for the old one into it.

    The other machine stands as the one before did: there is no reading of it yet.
    """
    other = "binary_sensor.filler_running_2"
    await lose(hass, other)
    account.rename(RUNNING, other)
    account.line = {RUNNING, other}
    await select(hass, line, other, SPEED, BOTTLES)
    since = second()
    await wait(hass, freezer, 200)
    stood(hass, other, "off", timedelta(), device_class="running")
    await minutes(hass, freezer, 30)
    assert account.marks == []
    assert account.fresh == [(other, 0.0, since + 200)]
    assert len(account.signs) >= 29


async def test_a_tag_that_goes_on_under_another_entity_is_not_lost_with_the_one_before(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    other = "binary_sensor.filler_running_2"
    stood(hass, other, "off", timedelta(hours=1), device_class="running")
    hass.config_entries.async_update_entry(
        line,
        options={
            **line.options,
            CONF_ENTITIES: [other, SPEED, BOTTLES],
            CONF_SEND_AS: {other: RUNNING},
        },
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    await minutes(hass, freezer, 30)
    assert account.marks == []
    assert len(account.signs) >= 29


async def test_a_mark_that_was_stored_before_a_crash_is_known_to_be(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """Its answer was cut off. Sent again it says the same, and here it is known what is lost."""

    async def cut(readings: list[LostReading]) -> None:
        for row in readings:
            domain, _, name = row.tag.partition(".")
            account.stored.append(f"{LOST},domain={domain},entity_id={name} value={row.value} {row.at}")
        raise TagHistorianUnansweredError("cut off")

    account.before_a_mark = cut
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    assert account.marks == [(RUNNING, 0.0, gone)]
    account.before_a_mark = None
    await wait(hass, freezer, 5)
    await crash(hass, line, hass_storage)
    freezer.tick(timedelta(seconds=60))
    await on(hass, line, freezer, takes=60)
    await wait(hass, freezer, 130)
    assert told_as_lost(hass) == [RUNNING]
    assert set(account.marks) == {(RUNNING, 0.0, gone)}


async def test_right_after_a_start_it_is_not_said_of_a_moment_before_a_device_was_back(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Home Assistant has just started, and a batch is on its way. A device comes back meanwhile.

    Of what waits it is said that all was as it had been until the second before. The
    device was gone then, and nobody had told Tag Historian: whether it is has yet to
    be seen in the half minute after the start.
    """
    await off(hass, line)
    freezer.tick(timedelta(hours=1))
    account.signs.clear()
    await lose(hass, RUNNING)
    hass.states.async_set(HALL, "18.5", hass.states.get(HALL).attributes)
    back: list[int] = []

    async def meanwhile(_body: str) -> None:
        if not back:
            freezer.tick(timedelta(seconds=2))
            await change(hass, RUNNING, "on")
            back.append(second())
            freezer.tick(timedelta(seconds=1))

    account.before = meanwhile
    await on(hass, line, freezer, takes=10)
    await change(hass, HALL, 18.6)
    await wait(hass, freezer, 60)
    assert back
    assert account.signs
    assert [at for _, at in account.signs if at < back[0]] == []


async def test_killed_in_the_second_of_a_mark_the_next_run_knows_what_it_said(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """Meanwhile the device is back as it was: to whoever does not know of the mark nothing is new."""
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 299)
    while not account.marks:
        await pass_time(hass, freezer, 1)
    assert account.marks == [(RUNNING, 0.0, gone)]
    await crash(hass, line, hass_storage)
    freezer.tick(timedelta(seconds=60))
    stood(hass, RUNNING, "off", timedelta(), device_class="running")
    await on(hass, line, freezer, takes=60)
    await wait(hass, freezer, 60)
    assert account.shown(RUNNING) == 0.0
    assert told_as_lost(hass) == []


async def test_lost_in_an_outage_right_after_a_restart_it_is_marked_too(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Tag Historian cannot be asked which ones it wants to know of. It said so before."""
    await off(hass, line)
    account.down = True
    freezer.tick(timedelta(seconds=60))
    await on(hass, line, freezer, takes=60)
    await wait(hass, freezer, 60)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 60)
    account.down = False
    await wait(hass, freezer, 400)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (0.0, back)]


@pytest.mark.parametrize("crashes", [1, 2])
async def test_lost_a_second_time_after_a_crash_in_an_outage_it_is_marked_again(
    hass: HomeAssistant,
    account: Account,
    line: MockConfigEntry,
    freezer,
    hass_storage,
    recorder,
    crashes: int,
) -> None:
    """And back again before there is a connection. The recorder is not read until then."""
    account.down = True
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 900)
    await change(hass, RUNNING, "on")
    back = second()
    recorder.record(RUNNING, "on", dt_util.utcnow())
    await wait(hass, freezer, 20)
    await crash(hass, line, hass_storage)
    freezer.tick(timedelta(seconds=30))
    await on(hass, line, freezer, takes=20)
    await wait(hass, freezer, 400)
    if crashes == 2:
        await crash(hass, line, hass_storage)
        freezer.tick(timedelta(seconds=30))
        await lose(hass, RUNNING)
        await on(hass, line, freezer, takes=20)
    again = await lose(hass, RUNNING)
    await wait(hass, freezer, 900)
    await change(hass, RUNNING, "off")
    at_last = second()
    await wait(hass, freezer, 60)
    account.down = False
    await wait(hass, freezer, 200)
    story = account.story(RUNNING)
    assert story[-4:-2] == [(LOST, gone), (1.0, back)]
    assert story[-2][0] == LOST
    assert again - 60 <= story[-2][1] <= again
    assert story[-1] == (0.0, at_last)


async def test_a_line_comes_to_go_by_one_that_changed_while_nobody_listened(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """There is no recorder that says so. Until then nobody had to know what its tag stands at."""
    account.line = {SPEED}
    await minutes(hass, freezer, 3)
    await off(hass, line)
    freezer.tick(timedelta(seconds=20))
    await change(hass, RUNNING, "on")
    changed = second()
    await on(hass, line, freezer, takes=20)
    await minutes(hass, freezer, 3)
    account.line = {SPEED, RUNNING}
    await minutes(hass, freezer, 3)
    assert account.story(RUNNING)[-1] == (1.0, changed)


async def test_which_ones_it_wants_to_know_of_is_known_after_a_crash_too(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """The line goes by one more of them. Nothing else has changed since, and it cannot be asked."""
    account.line = {RUNNING, SPEED, HALL}
    await minutes(hass, freezer, 3)
    await crash(hass, line, hass_storage)
    account.down = True
    freezer.tick(timedelta(seconds=60))
    await on(hass, line, freezer, takes=60)
    await wait(hass, freezer, 60)
    gone = await lose(hass, HALL)
    await wait(hass, freezer, 400)
    await change(hass, HALL, 19.4)
    back = second()
    await wait(hass, freezer, 60)
    account.down = False
    await wait(hass, freezer, 400)
    assert account.story(HALL)[-2:] == [(LOST, gone), (19.4, back)]


async def test_what_is_known_of_it_is_known_from_the_file_of_a_version_without_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """The first run after the update: nothing has been sent of it since, and it is lost."""
    await off(hass, line)
    del _saved(hass_storage)["loss"]
    freezer.tick(timedelta(seconds=60))
    await on(hass, line, freezer)
    await wait(hass, freezer, 60)
    gone = await lose(hass, SPEED)
    await wait(hass, freezer, 310)
    assert account.marks == [(SPEED, 0.0, gone)]
    assert account.asked_what_was_last == 0, "the state it was in is known here"


async def test_tag_historian_is_asked_once_at_a_time_and_the_mark_goes_with_its_answer(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    await off(hass, line)
    del _saved(hass_storage)["loss"]
    await lose(hass, SPEED)
    await on(hass, line, freezer)
    asked = 0
    answered = asyncio.Event()

    async def after_a_while() -> dict[str, LastReading]:
        nonlocal asked
        asked += 1
        await answered.wait()
        return await account.async_get_last_readings()

    line.runtime_data.client.async_get_last_readings.side_effect = after_a_while
    for _ in range(10):
        freezer.tick(timedelta(seconds=61))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin(50)
    assert (asked, account.marks) == (1, [])
    answered.set()
    await spin(50)
    await wait(hass, freezer, 3)
    assert [tag for tag, _, _ in account.marks] == [SPEED]


async def test_tag_historian_is_not_asked_while_it_wants_to_be_left_alone(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    await off(hass, line)
    del _saved(hass_storage)["loss"]
    await lose(hass, SPEED)
    await on(hass, line, freezer)
    await wait(hass, freezer, 200)

    async def busy(_body: str) -> WriteResult:
        return WriteResult(WriteOutcome.UNAVAILABLE, retry_after=600)

    account.before = busy
    await change(hass, HALL, 30)
    await wait(hass, freezer, 500)
    assert account.asked_what_was_last == 0
    account.before = None
    await wait(hass, freezer, 200)
    assert account.asked_what_was_last == 1
    assert [tag for tag, _, _ in account.marks] == [SPEED]


@pytest.mark.parametrize("how", ["unavailable", None], ids=str)
async def test_of_one_that_was_lost_before_anybody_noticed_tag_historian_knows_the_last_value(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage, how
) -> None:
    """Its battery was empty when this version came. Everything else goes on, and the line with it."""
    await change(hass, SPEED, 12.5)
    await wait(hass, freezer, 10)
    await off(hass, line)
    del _saved(hass_storage)["loss"]
    await lose(hass, SPEED, how)
    freezer.tick(timedelta(days=3))
    account.cannot_tell = TagHistorianAnsweredError("answered 500")
    account.signs.clear()
    await on(hass, line, freezer, takes=60)
    has_started = second()
    assert account.signs == [(has_started, has_started)], "the question which ones it is to tell of"
    account.signs.clear()
    await wait(hass, freezer, 500)
    assert (account.marks, account.signs) == ([], []), "it is not said that all is as it was"
    account.cannot_tell = None
    await wait(hass, freezer, 70)
    assert account.marks == [(SPEED, 12.5, has_started)]
    assert told_as_lost(hass) == [SPEED]
    assert account.asked_what_was_last == 1
    await minutes(hass, freezer, 30)
    assert len(account.signs) >= 29
    assert (len(account.marks), account.asked_what_was_last) == (1, 1)


@pytest.mark.parametrize("known_by", ["its state", "the registry", "tag historian"])
async def test_a_meter_that_was_lost_before_anybody_noticed_is_not_marked_either(
    hass: HomeAssistant, account: Account, chosen, freezer, known_by: str
) -> None:
    """Nor one Tag Historian has nothing of."""
    freezer.move_to(T0)
    energy, now = "sensor.energy", dt_util.utcnow().timestamp()
    if known_by == "its state":
        hass.states.async_set(energy, "unavailable", {"state_class": "total"}, timestamp=now)
    elif known_by == "the registry":
        er.async_get(hass).async_get_or_create(
            "sensor", "test", "energy", suggested_object_id="energy",
            capabilities={"state_class": "total_increasing"},
        )
    stand(hass)
    account.line = {RUNNING, energy}
    if known_by != "tag historian":
        account.stored = [f"kWh,domain=sensor,entity_id=energy value=5 {int(now) - 3600}"]
    await chosen(*LINE, energy)
    await minutes(hass, freezer, 30)
    assert account.marks == []
    assert account.asked_what_was_last == (known_by == "tag historian")
    assert len(account.signs) >= 25


@pytest.mark.parametrize("connected", [True, False])
async def test_a_meter_that_takes_its_time_after_a_start_is_not_marked_and_says_it_once(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, connected: bool
) -> None:
    """Tag Historian may take for a level what is a count here, and ask to be told of it."""
    account.line = {RUNNING, BOTTLES}
    await minutes(hass, freezer, 3)
    await off(hass, line)
    freezer.tick(timedelta(minutes=10))
    await lose(hass, BOTTLES)
    await on(hass, line, freezer, takes=20)
    await wait(hass, freezer, 120)
    assert account.marks == []
    account.down = not connected
    await change(hass, BOTTLES, 5121)
    await wait(hass, freezer, 1800)
    account.down = False
    await wait(hass, freezer, 120)
    assert [value for value, _ in account.story(BOTTLES)] == [5120, 5121]


@pytest.mark.parametrize(
    "nonsense",
    [
        None,
        [],
        "x",
        {"tags": 5, "last": 5, "marked": "x", "marks": {}},
        {"tags": [None, 7], "last": [[], [RUNNING], [RUNNING, "x", 1, None], 3], "marks": [[RUNNING, 1]]},
        {"last": [[RUNNING, float("nan"), 0, None]], "marked": [["sensor.gone", 1, 2, "m"]]},
        {"marks": [[RUNNING, 1, True, 5]], "marked": [[RUNNING, None, None, None]]},
    ],
    ids=str,
)
async def test_nonsense_in_the_file_is_let_go_of(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage, nonsense
) -> None:
    await off(hass, line)
    _saved(hass_storage)["loss"] = nonsense
    freezer.tick(timedelta(seconds=60))
    await on(hass, line, freezer)
    await wait(hass, freezer, 60)
    account.stored = [row for row in account.stored if not row.startswith(LOST)]
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    assert account.marks == [(RUNNING, 0.0, gone)]


# --------------------------------------------------------------------------
# Its place among the readings
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("how", "stops"),
    [
        ("", ""),
        *((how, stops) for how in ("reload", "restart") for stops in ("lost", "marked", "back")),
        # Not when it was lost again: nothing that is left knows that it had been back.
        *(("crash", stops) for stops in ("marked", "back")),
    ],
)
async def test_after_an_outage_everything_comes_in_the_order_it_was(
    hass: HomeAssistant,
    account: Account,
    recorder,
    line: MockConfigEntry,
    freezer,
    hass_storage,
    how: str,
    stops: str,
) -> None:
    """The device lost twice while nothing got through, and Home Assistant stopped in the middle."""

    async def runs() -> tuple[float, int]:
        await change(hass, RUNNING, "on")
        recorder.record(RUNNING, "on", dt_util.utcnow())
        return 1.0, second()

    async def stop(when: str) -> None:
        if when != stops:
            return
        if how == "reload":
            assert await hass.config_entries.async_reload(line.entry_id)
            await hass.async_block_till_done(wait_background_tasks=True)
            return
        if how == "crash":
            await wait(hass, freezer, 40)  # what matters is written within half a minute
            await crash(hass, line, hass_storage)
        else:
            await off(hass, line)
        await on(hass, line, freezer)

    account.down = True
    told = [await runs()]
    await wait(hass, freezer, 60)
    for number in range(2):
        told.append((LOST, await lose(hass, RUNNING)))
        recorder.record(RUNNING, "unavailable", dt_util.utcnow())
        await wait(hass, freezer, 60)
        if number:
            await stop("lost")
        await wait(hass, freezer, 400)
        if number:
            await stop("marked")
        await wait(hass, freezer, 60)
        told.append(await runs())
        await wait(hass, freezer, 60)
        if number:
            await stop("back")
    account.down = False
    await wait(hass, freezer, 400)
    if stops == "lost" and how != "reload":
        # Lost before a start: from the start on.
        told[3] = (LOST, account.marks[-1][2])
        assert account.marks[-1][2] > account.marks[0][2]
    assert account.story(RUNNING)[1:] == told
    assert account.shown(RUNNING) == 1.0


async def test_in_a_long_outage_the_last_of_them_are_kept(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, monkeypatch
) -> None:
    monkeypatch.setattr(forwarder_module, "MAX_MARKS", 3)
    account.down = True
    told = []
    for _ in range(5):
        told.append((LOST, await lose(hass, RUNNING)))
        await wait(hass, freezer, 310)
        await change(hass, RUNNING, "off")
        told.append((0.0, second()))
        await wait(hass, freezer, 60)
    account.down = False
    await wait(hass, freezer, 400)
    assert account.story(RUNNING)[1:] == [told[1], told[3], *told[4:]]


async def test_what_other_devices_say_does_not_wait_for_it_longer_than_it_must(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    account.down = True
    await lose(hass, RUNNING)
    for step in range(60):
        await wait(hass, freezer, 10)
        await change(hass, HALL, 10 + step / 10)
    account.down = False
    await wait(hass, freezer, 40)
    assert len(account.marks) == 1
    assert [value for tag, value, _ in account.fresh if tag == HALL] == [
        10 + step / 10 for step in range(60)
    ]


async def test_what_another_device_says_goes_with_what_came_before_the_mark(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Of the lost one something older is waiting, so the mark does. Nobody else has to."""
    account.down = True
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 20)
    await lose(hass, RUNNING)
    await wait(hass, freezer, 20)
    await change(hass, HALL, 25)
    await wait(hass, freezer, 400)
    account.down = False
    requests = account.requests
    await wait(hass, freezer, 40)
    assert [Account.name(row) for row in account.stored[len(LINE) :]] == [RUNNING, HALL, RUNNING]
    assert account.stored[-1].startswith(LOST)
    assert account.requests == requests + 1


async def test_with_a_buffer_that_ran_over_it_still_ends_as_it_is(
    hass: HomeAssistant, account: Account, chosen, freezer, monkeypatch
) -> None:
    """The return was let go of, there is no recorder to give it back, and nothing changes any more."""
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 8)
    freezer.move_to(T0)
    account.line = {RUNNING}
    stand(hass)
    await chosen(*LINE, min_interval=3600 * 24)
    await wait(hass, freezer, 60)
    account.down = True
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "off")
    hass.states.async_remove(HALL)
    for step in range(20):
        # Each of them another entity's first: no interval holds it back.
        account.line.add(HALL)
        await wait(hass, freezer, 310)
        async_get_stats(hass, "test_entry")
        hass.config_entries.async_entries(DOMAIN)[0].runtime_data.forwarder._last_sent.pop(HALL, None)
        stood(hass, HALL, step, timedelta())
        await spin(3)
    assert async_get_stats(hass, "test_entry").dropped_overflow > 0
    account.down = False
    await wait(hass, freezer, 200)
    assert account.marks == [(RUNNING, 0.0, gone)]
    assert account.shown(RUNNING) == 0.0


async def test_read_back_from_the_recorder_it_is_in_its_place_too(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch
) -> None:
    """The buffer ran over in an outage in which the device was lost twice."""
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 10)
    freezer.move_to(T0)
    account.line = {RUNNING}
    stand(hass)
    await chosen(*LINE)
    await wait(hass, freezer, 60)

    async def recorded(entity_id: str, value) -> None:
        await change(hass, entity_id, value)
        recorder.record(entity_id, str(value), dt_util.utcnow())

    account.down = True
    told = []
    for number in range(2):
        told.append((LOST, await lose(hass, RUNNING)))
        for step in range(40):
            await wait(hass, freezer, 10)
            await recorded(HALL, number * 100 + step)
        await recorded(RUNNING, "off")
        told.append((0.0, second()))
        for step in range(40):
            await wait(hass, freezer, 10)
            await recorded(HALL, number * 100 + 50 + step)
    account.down = False
    await wait(hass, freezer, 300)
    assert async_get_stats(hass, "test_entry").dropped_overflow > 0
    assert account.story(RUNNING)[1:] == told
    assert account.shown(RUNNING) == 0.0


async def test_what_lies_between_two_runs_goes_before_it(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer
) -> None:
    """It ran while this was not there to hear it. The first run left something, and the second."""
    freezer.move_to(T0)
    account.line = {RUNNING}
    stand(hass)
    made = await chosen(*LINE)
    await wait(hass, freezer, 60)

    async def recorded(entity_id: str, value) -> None:
        await change(hass, entity_id, value)
        recorder.record(entity_id, str(value), dt_util.utcnow())

    account.down = True
    await recorded(HALL, 25)
    await wait(hass, freezer, 20)
    await off(hass, made)
    missed(hass, recorder, freezer, RUNNING, "on")
    told = [(1.0, second())]
    freezer.tick(timedelta(seconds=20))
    await on(hass, made, freezer)
    await wait(hass, freezer, 60)
    told.append((LOST, await lose(hass, RUNNING)))
    await wait(hass, freezer, 400)
    await recorded(RUNNING, "on")
    told.append((1.0, second()))
    await wait(hass, freezer, 20)
    await off(hass, made)
    freezer.tick(timedelta(seconds=20))
    account.down = False
    await on(hass, made, freezer)
    await wait(hass, freezer, 400)
    assert account.story(RUNNING)[1:] == told


@pytest.mark.parametrize("back", [False, True])
async def test_it_waits_for_what_the_recorder_is_still_to_give(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch, back: bool
) -> None:
    """It ran before it was lost, and the buffer let go of that. What is left there is from after it, or nothing."""
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 10)
    freezer.move_to(T0)
    account.line = {RUNNING}
    stand(hass)
    await chosen(*LINE)
    await wait(hass, freezer, 60)
    answered = asyncio.Event()

    async def after_a_while(hass: HomeAssistant, entity_id: str, start: datetime, end: datetime):
        await answered.wait()
        return await recorder.read(hass, entity_id, start, end)

    monkeypatch.setattr("custom_components.tag_historian.history.async_recorded_states", after_a_while)

    async def goes_by(seconds: int) -> None:
        freezer.tick(timedelta(seconds=seconds))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin(50)

    async def recorded(entity_id: str, value) -> None:
        await change(hass, entity_id, value)
        recorder.record(entity_id, str(value), dt_util.utcnow())

    account.down = True
    await recorded(RUNNING, "on")
    told = [(1.0, second())]
    await goes_by(20)
    told.append((LOST, await lose(hass, RUNNING)))
    for step in range(40):
        await goes_by(10)
        await recorded(HALL, 100 + step)
    if back:
        await recorded(RUNNING, "on")
        told.append((1.0, second()))
    account.down = False
    for _ in range(5):
        await goes_by(61)
    assert account.marks == []
    answered.set()
    await wait(hass, freezer, 130)
    assert account.story(RUNNING)[1:] == told


async def test_it_waits_until_tag_historian_has_said_what_it_has(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """A reading of it was cut off on its way. It is older than the mark, and may have to go again."""
    await wait(hass, freezer, 20)

    async def cut(_body: str) -> WriteResult | None:
        raise TagHistorianUnansweredError("cut off")

    account.before = cut
    await change(hass, RUNNING, "on")
    heard = second()
    await wait(hass, freezer, 3)
    account.before = None
    account.cannot_tell = TagHistorianConnectionError("a gateway in front of it")
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    assert account.marks == []
    account.cannot_tell = None
    await wait(hass, freezer, 60)
    assert account.story(RUNNING)[-2:] == [(1.0, heard), (LOST, gone)]


# --------------------------------------------------------------------------
# When it is not taken
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("answer", "again_in", "at_most", "card"),
    [
        (TagHistorianAuthError("no"), 30, 40, "reauth"),
        (TagHistorianConnectionError("no route"), 30, 40, ""),
        (TagHistorianBusyError("busy", retry_after=200), 200, 210, ""),
        (TagHistorianAllowanceError("spent"), 900, 910, "daily_quota"),
        (TagHistorianAnsweredError("500"), 60, 80, ""),
        (ValueError("nobody thought of this"), 60, 80, ""),
    ],
    ids=lambda value: type(value).__name__ if isinstance(value, Exception) else str(value),
)
async def test_it_goes_again_when_it_is_time_and_nobody_is_told_that_all_is_as_it_was(
    hass: HomeAssistant,
    account: Account,
    line: MockConfigEntry,
    freezer,
    answer: Exception,
    again_in: int,
    at_most: int,
    card: str,
) -> None:
    tried: list[int] = []

    async def no(_readings: list[LostReading]) -> None:
        tried.append(second())
        if len(tried) == 1:
            raise answer

    account.before_a_mark = no
    account.spent = isinstance(answer, TagHistorianAllowanceError)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    assert len(tried) == 1
    account.signs.clear()
    if card == "reauth":
        flows = hass.config_entries.flow.async_progress_by_handler(DOMAIN)
        assert [flow["context"]["source"] for flow in flows] == [SOURCE_REAUTH]
    elif card:
        assert any(card in issue_id for _, issue_id in ir.async_get(hass).issues)
    while len(tried) == 1 and second() - tried[0] < 2000:
        assert account.signs == []
        await wait(hass, freezer, 5)
    assert again_in <= tried[1] - tried[0] <= at_most
    assert account.marks == [(RUNNING, 0.0, gone)]
    await minutes(hass, freezer, 2)
    assert len(account.signs) >= 1
    assert not any("daily_quota" in issue_id for _, issue_id in ir.async_get(hass).issues)
    assert async_get_stats(hass, line.entry_id).last_error == ""


async def test_one_that_is_never_taken_is_tried_less_and_less_and_holds_up_no_reading(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, caplog
) -> None:
    tried: list[int] = []

    async def no(_readings: list[LostReading]) -> None:
        tried.append(second())
        raise TagHistorianAnsweredError("/api/measurements/batch answered 400")

    account.before_a_mark = no
    await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    account.signs.clear()
    for step in range(60):
        await change(hass, HALL, 10 + step / 10)
        await wait(hass, freezer, 60)
    assert len(tried) <= 9
    assert [value for tag, value, _ in account.fresh if tag == HALL] == [
        10 + step / 10 for step in range(60)
    ]
    assert account.signs == [], "not everything is as it was, and that could not be told"
    assert why_not(hass) == "readings are waiting to be sent"
    warned = [row for row in caplog.records if row.levelname == "WARNING" and RUNNING in row.message]
    assert 1 <= len(warned) <= 2, "once an hour"

    # Back: that says all there is to say, and nothing is left of the mark.
    requests = account.requests
    await change(hass, RUNNING, "off")
    await change(hass, HALL, 30)
    back = second()
    await wait(hass, freezer, 3)
    assert account.fresh[-2:] == [(RUNNING, 0.0, back), (HALL, 30.0, back)]
    assert account.requests == requests + 1, "what is behind it does not wait either"
    count = len(tried)
    await minutes(hass, freezer, 30)
    assert (len(tried), account.marks) == (count, [])
    assert len(account.signs) >= 25


async def test_refused_together_each_is_tried_by_itself(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    tried: list[list[str]] = []

    async def not_that_one(readings: list[LostReading]) -> None:
        tried.append([row.tag for row in readings])
        if any(row.tag == SPEED for row in readings):
            raise TagHistorianAnsweredError("/api/measurements/batch answered 400")

    account.before_a_mark = not_that_one
    await lose(hass, SPEED)
    await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    assert tried == [[SPEED, RUNNING]]
    await wait(hass, freezer, 600)
    assert [tag for tag, _, _ in account.marks] == [RUNNING]
    assert all(len(tags) == 1 for tags in tried[1:])
    assert told_as_lost(hass) == [RUNNING]


async def test_many_that_are_never_taken_do_not_keep_another_from_its_turn(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """Each of them is tried less and less often, and one a minute is tried at most."""
    freezer.move_to(T0)
    many = [f"sensor.press_{number}" for number in range(20)]

    async def the_last_alone(readings: list[LostReading]) -> None:
        if [row.tag for row in readings] != many[-1:]:
            raise TagHistorianAnsweredError("/api/measurements/batch answered 400")

    account.line, account.before_a_mark = set(many), the_last_alone
    for entity_id in many:
        stood(hass, entity_id, 1, timedelta(hours=1))
    await chosen(*many)
    await wait(hass, freezer, 60)
    for entity_id in many:
        await lose(hass, entity_id)
    await wait(hass, freezer, 310 + 60 * 24)
    assert [tag for tag, _, _ in account.marks] == many[-1:]


@pytest.mark.parametrize(
    "answer",
    [
        TagHistorianConnectionError("no route"),
        TagHistorianUnansweredError("no answer"),
        TagHistorianBusyError("busy", retry_after=20),
        TagHistorianAuthError("no"),
    ],
    ids=lambda answer: type(answer).__name__,
)
async def test_where_marks_alone_do_not_get_through_no_reading_waits_for_them(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, answer: Exception
) -> None:
    """They go another way in than readings do, and something may be wrong with that one."""
    tried: list[int] = []

    async def no(_readings: list[LostReading]) -> None:
        tried.append(second())
        raise answer

    account.before_a_mark = no
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    for step in range(60):
        await change(hass, HALL, 10 + step / 10)
        await wait(hass, freezer, 60)
        assert account.readings[-1][:2] == (HALL, 10 + step / 10), "an hour, and none is late"
    assert len(tried) <= 14, "and they are tried ever more seldom"

    account.before_a_mark = None
    await wait(hass, freezer, 910)
    assert account.marks == [(RUNNING, 0.0, gone)]
    assert told_as_lost(hass) == [RUNNING]


async def test_a_mark_is_not_given_up_for_a_reading_that_did_not_get_through(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """The mark was refused, and rests. The device is back, and then there is no connection for a while."""

    async def refused(_readings: list[LostReading]) -> None:
        raise TagHistorianAnsweredError("oops")

    account.before_a_mark = refused
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    account.before_a_mark = None
    account.down = True
    await change(hass, RUNNING, "on")
    back = second()
    await wait(hass, freezer, 900)
    account.down = False
    await wait(hass, freezer, 60)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (1.0, back)]


@pytest.mark.parametrize(
    "answer",
    [TagHistorianConnectionError("no route"), TagHistorianBusyError("busy", retry_after=20)],
    ids=lambda answer: type(answer).__name__,
)
async def test_hours_of_errors_and_no_answer_to_the_marks_cost_no_reading(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, answer: Exception
) -> None:
    """All but one entity's readings wait for the mark, and that one's are answered with an error each time."""

    async def no(_readings: list[LostReading]) -> None:
        raise answer

    async def broken(_body: str) -> WriteResult:
        return WriteResult(WriteOutcome.SERVER_ERROR, message="oops")

    account.before_a_mark, account.before = no, broken
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    await change(hass, HALL, 9.5)
    await wait(hass, freezer, 20)
    await change(hass, RUNNING, "on")
    back = second()
    want = [9.5]
    for step in range(180):
        await wait(hass, freezer, 60)
        want.append(10 + step / 10)
        await change(hass, HALL, want[-1])
    account.before_a_mark = account.before = None
    await wait(hass, freezer, 900)
    assert [value for name, value, _ in account.readings if name == HALL][-len(want) :] == want
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (1.0, back)]
    assert line.runtime_data.forwarder.stats.dropped_quota == 0


@pytest.mark.parametrize("starts", [1, 2])
@pytest.mark.parametrize("others", [0, 4])
@pytest.mark.parametrize(
    "answer",
    [TagHistorianConnectionError("no route"), TagHistorianBusyError("busy", retry_after=20)],
    ids=lambda answer: type(answer).__name__,
)
async def test_nor_after_a_restart_when_none_of_them_may_go_before_the_others(
    hass: HomeAssistant,
    account: Account,
    line: MockConfigEntry,
    freezer,
    recorder,
    answer: Exception,
    others: int,
    starts: int,
) -> None:
    """What an earlier run left goes in order. Its first one waits for the mark, and may be the only one."""

    async def no(_readings: list[LostReading]) -> None:
        raise answer

    account.before_a_mark = no
    await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    await change(hass, RUNNING, "on")
    recorder.record(RUNNING, "on", dt_util.utcnow())
    for step in range(others):
        await wait(hass, freezer, 11)
        await change(hass, HALL, 30 + step)
        recorder.record(HALL, str(30 + step), dt_util.utcnow())
    for _ in range(starts):
        await off(hass, line)
        freezer.tick(timedelta(seconds=20))
        await on(hass, line, freezer)
        await wait(hass, freezer, 5)
    late = []
    for step in range(30):
        await change(hass, HALL, 10 + step / 10)
        recorder.record(HALL, str(10 + step / 10), dt_util.utcnow())
        await wait(hass, freezer, 60)
        if account.readings[-1][:2] != (HALL, 10 + step / 10):
            late.append(step)
    assert late in ([], [0], [0, 1], [0, 1, 2]), "some minutes, and then none is late"
    assert account.shown(RUNNING) == 1.0


@pytest.mark.parametrize("restarted", [False, True])
async def test_where_nothing_at_all_gets_through_no_mark_is_given_up(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, recorder, restarted: bool
) -> None:
    """Also when the only reading that waits is one that waits for a mark."""
    account.down = True
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "on")
    recorder.record(RUNNING, "on", dt_util.utcnow())
    back = second()
    if restarted:
        await off(hass, line)
        assert account.asked_if_there == 0, "no time is spent on that while it stops"
        freezer.tick(timedelta(seconds=20))
        await on(hass, line, freezer)
    await wait(hass, freezer, 3600)
    assert account.asked_if_there <= 121, "with every try, and not in between"
    account.down = False
    await wait(hass, freezer, 60 if not restarted else 400)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (1.0, back)]


async def test_after_an_outage_no_reading_goes_past_a_mark_that_gets_no_answer_at_first(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """A connection that comes and goes. The time it was lost for would not be known any more."""
    account.down = True
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "on")
    back = second()
    await change(hass, HALL, 21)
    left = 2

    async def not_yet(_readings: list[LostReading]) -> None:
        nonlocal left
        if left:
            left -= 1
            raise TagHistorianConnectionError("no route")

    account.before_a_mark = not_yet
    account.down = False
    await wait(hass, freezer, 200)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (1.0, back)]
    assert (HALL, 21.0, back) in account.readings


async def test_of_the_time_one_was_gone_and_nobody_could_be_told_nothing_is_said(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """It is back, and what it says goes past the mark. Until then not everything was as it had been."""

    async def no(_readings: list[LostReading]) -> None:
        raise TagHistorianAnsweredError("/api/measurements/batch answered 400")

    account.before_a_mark = no
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 900)
    account.signs.clear()
    await change(hass, SPEED, 4)
    await wait(hass, freezer, 5)
    await change(hass, RUNNING, "off")
    back = second()
    await change(hass, SPEED, 5)  # the interval holds that back: it waits when the other is taken
    await wait(hass, freezer, 120)
    assert account.shown(RUNNING) == 0.0
    assert account.signs
    assert [at for _, at in account.signs if gone <= at < back] == []


async def test_one_ahead_of_its_clock_is_refused_alone_and_told_later(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    ahead = True

    async def the_second(readings: list[LostReading]) -> set[int]:
        return {index for index, row in enumerate(readings) if row.tag == RUNNING and ahead}

    account.before_a_mark = the_second
    await lose(hass, SPEED)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    assert [tag for tag, _, _ in account.marks] == [SPEED]
    ahead = False
    await wait(hass, freezer, 120)
    assert account.marks[1:] == [(RUNNING, 0.0, gone)]


@pytest.mark.parametrize("restarted", [False, True])
async def test_a_tag_that_is_not_there_any_more_keeps_nobody_from_asking_again(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, restarted: bool
) -> None:
    """It was deleted in Tag Historian, and the plan is full. Nothing goes by it."""

    async def no_room(readings: list[LostReading]) -> None:
        if any(row.tag == SPEED for row in readings):
            account.line = {RUNNING}
            raise TagHistorianNoTagError("answered 402", tag=SPEED)

    account.before_a_mark = no_room
    speed = await lose(hass, SPEED)
    gone = await lose(hass, RUNNING)
    if restarted:
        account.down = True
        await wait(hass, freezer, 400)
        await off(hass, line)
        account.down = False
        await on(hass, line, freezer)
        await wait(hass, freezer, 5)
    else:
        await wait(hass, freezer, 303)
    assert account.marks == [(RUNNING, 0.0, gone)], "at once, without the other"
    account.signs.clear()
    await minutes(hass, freezer, 30)
    assert len(account.marks) == 1
    assert len(account.signs) >= 29

    # There again, and a line goes by it.
    account.before_a_mark = None
    account.line = {RUNNING, SPEED}
    await minutes(hass, freezer, 7)
    assert [tag for tag, _, _ in account.marks] == [RUNNING, SPEED]
    assert restarted or account.marks[1] == (SPEED, 0.0, speed)


async def test_a_tag_named_in_a_refusal_that_none_is_for_is_a_refusal_like_any_other(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    tried = []

    async def no_room(_readings: list[LostReading]) -> None:
        tried.append(second())
        raise TagHistorianNoTagError("answered 402", tag="another.one")

    account.before_a_mark = no_room
    await lose(hass, RUNNING)
    await wait(hass, freezer, 900)
    assert 1 < len(tried) < 6


# --------------------------------------------------------------------------
# Which ones Tag Historian wants to be told of
# --------------------------------------------------------------------------


async def test_a_line_made_while_a_device_is_lost_learns_since_when(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await change(hass, HALL, 21)
    await wait(hass, freezer, 30)
    gone = await lose(hass, HALL)
    await minutes(hass, freezer, 60)
    assert account.marks == []
    account.line = {RUNNING, HALL}
    await minutes(hass, freezer, 2)
    assert account.marks == [(HALL, 21.0, gone)]


async def test_a_line_that_is_deleted_while_a_mark_waits_does_not_get_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """And a device marked before that is back is said to be back all the same."""
    await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    assert len(account.marks) == 1
    await lose(hass, SPEED)
    forwarder = line.runtime_data.forwarder
    account.before_a_mark = _refuse
    await wait(hass, freezer, 310)
    assert len(forwarder._marks) == 1
    forwarder.loss.want(frozenset())
    assert forwarder._marks == []
    account.line = None
    await minutes(hass, freezer, 20)
    assert len(account.marks) == 1
    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 3)
    assert account.story(RUNNING)[-1] == (0.0, back)


async def _refuse(_readings: list[LostReading]) -> None:
    raise TagHistorianAnsweredError("answered 400")


# --------------------------------------------------------------------------
# Another name, another device, another time
# --------------------------------------------------------------------------


async def test_a_renamed_entity_is_not_lost_under_its_old_name(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    old, new = "sensor.press", "sensor.press_4"
    er.async_get(hass).async_get_or_create("sensor", "test", "press", suggested_object_id="press")
    stood(hass, old, 5, timedelta(hours=1))
    account.line = {old}
    made = await chosen(old)
    made.runtime_data.client.async_get_tag_index.return_value = {old: old}
    await wait(hass, freezer, 60)

    er.async_get(hass).async_update_entity(old, new_entity_id=new)
    hass.states.async_remove(old)
    stood(hass, new, 5, timedelta())
    await hass.async_block_till_done(wait_background_tasks=True)
    assert made.options[CONF_ENTITIES] == [new]
    await wait(hass, freezer, 900)
    assert account.marks == []

    # Lost, it is marked in the tag its readings go to.
    gone = await lose(hass, new)
    await wait(hass, freezer, 310)
    assert account.marks == [(old, 5.0, gone)]


async def test_renamed_while_it_is_lost_it_is_not_marked_again_and_comes_back(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    old, new = "sensor.press", "sensor.press_4"
    er.async_get(hass).async_get_or_create("sensor", "test", "press", suggested_object_id="press")
    stood(hass, old, 5, timedelta(hours=1))
    account.line = {old}
    made = await chosen(old, min_interval=3600)
    made.runtime_data.client.async_get_tag_index.return_value = {old: old}
    await wait(hass, freezer, 60)
    gone = await lose(hass, old)
    await wait(hass, freezer, 400)

    er.async_get(hass).async_update_entity(old, new_entity_id=new)
    hass.states.async_remove(old)
    stood(hass, new, "unavailable", timedelta())
    await hass.async_block_till_done(wait_background_tasks=True)
    await wait(hass, freezer, 900)
    assert account.marks == [(old, 5.0, gone)]
    assert told_as_lost(hass) == [new]
    await change(hass, new, 5)
    await wait(hass, freezer, 3)
    assert account.shown(old) == 5.0
    assert told_as_lost(hass) == []


async def test_a_mark_that_readings_have_gone_past_does_not_come_after_them(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """It was refused, the readings went without it, their answer never came - and then the power went."""
    account.before_a_mark = _refuse
    await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    await wait(hass, freezer, 40)  # written down
    key = f"tag_historian.{line.entry_id}.forwarder"
    disk = copy.deepcopy(hass_storage[key])
    assert len(disk["data"]["loss"]["marks"]) == 1

    async def cut(body: str) -> WriteResult | None:
        account.stored.extend(body.splitlines())
        raise TagHistorianUnansweredError("cut off")

    account.before = cut
    await change(hass, RUNNING, "off")
    await wait(hass, freezer, 3)
    account.before = account.before_a_mark = None
    await off(hass, line)
    hass_storage[key] = disk
    freezer.tick(timedelta(seconds=60))
    await on(hass, line, freezer)
    await wait(hass, freezer, 1000)
    assert account.marks == []
    assert account.shown(RUNNING) == 0.0


@pytest.mark.parametrize("measured_before", [False, True])
async def test_the_one_that_takes_its_place_undoes_the_mark(
    hass: HomeAssistant, account: Account, chosen, freezer, measured_before: bool
) -> None:
    """A replaced device (replacements.py): its successor goes on in the same history."""
    freezer.move_to(T0)
    old, new = "sensor.old_press", "sensor.new_press"
    stood(hass, old, 5, timedelta(hours=1))
    account.line = {old, new}
    made = await chosen(old, min_interval=3600)
    asked = made.runtime_data.client.async_get_last_readings
    await wait(hass, freezer, 60)
    if measured_before:
        stood(hass, new, 5, timedelta(minutes=1))
    gone = await lose(hass, old, None)
    await wait(hass, freezer, 400)
    assert account.marks == [(old, 5.0, gone)]

    # What the card's answer does, once Tag Historian has renamed the tag.
    if not measured_before:
        stood(hass, new, 5, timedelta(minutes=1))
    made.runtime_data.forwarder.succeed(old, new, since=T0.timestamp())
    made.runtime_data.forwarder.loss.look()  # it may be time for that right then
    account.rename(old, new)
    hass.config_entries.async_update_entry(made, options={**made.options, CONF_ENTITIES: [new]})
    await hass.async_block_till_done(wait_background_tasks=True)
    await wait(hass, freezer, 130)
    assert account.shown(new) == 5.0
    assert told_as_lost(hass) == []
    await minutes(hass, freezer, 30)
    assert len(account.marks) == 1
    assert asked.call_count <= 1, "whether it is the one it was that is not sent any more"


@pytest.mark.parametrize("there", [False, True])
async def test_the_one_that_takes_its_place_has_nothing_to_do_with_a_mark_that_was_not_taken(
    hass: HomeAssistant, account: Account, chosen, freezer, there: bool
) -> None:
    freezer.move_to(T0)
    old, new = "sensor.old_press", "sensor.new_press"
    stood(hass, old, 5, timedelta(hours=1))
    account.line = {old, new}
    made = await chosen(old)
    await wait(hass, freezer, 60)
    account.down = True
    await lose(hass, old, None)
    await wait(hass, freezer, 400)
    account.down = False
    if there:
        stood(hass, new, 5, timedelta())
    else:
        await lose(hass, new)
    since = second()

    made.runtime_data.forwarder.succeed(old, new, since=T0.timestamp())
    account.rename(old, new)
    hass.config_entries.async_update_entry(made, options={**made.options, CONF_ENTITIES: [new]})
    await hass.async_block_till_done(wait_background_tasks=True)
    await wait(hass, freezer, 900)
    assert account.marks == ([] if there else [(new, 5.0, since)])
    assert account.shown(new) == (5.0 if there else LOST)


async def test_one_that_was_sent_beside_it_is_not_lost_when_it_takes_its_place(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    old, new = "sensor.old_press", "sensor.new_press"
    stood(hass, old, 5, timedelta(hours=1))
    stood(hass, new, 6, timedelta(hours=1))
    account.line = {old, new}
    made = await chosen(old, new)
    await wait(hass, freezer, 60)
    await lose(hass, old, None)
    await wait(hass, freezer, 400)
    await change(hass, new, 7)
    await wait(hass, freezer, 5)
    assert told_as_lost(hass) == [old]

    made.runtime_data.forwarder.succeed(old, new)
    account.rename(old, new)
    account.settle()
    hass.config_entries.async_update_entry(made, options={**made.options, CONF_ENTITIES: [new]})
    await hass.async_block_till_done(wait_background_tasks=True)
    await minutes(hass, freezer, 30)
    assert account.shown(new) == 7.0
    assert (account.fresh, len(account.marks), told_as_lost(hass)) == ([], 1, [])


async def test_replaced_by_one_that_is_not_there_yet_it_has_the_last_value_of_the_one_before(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    old, new = "sensor.old_press", "sensor.new_press"
    stood(hass, old, 5, timedelta(hours=1))
    account.line = {old, new}
    made = await chosen(old)
    await wait(hass, freezer, 60)
    await lose(hass, old, None)
    await wait(hass, freezer, 100)
    gone = await lose(hass, new)

    made.runtime_data.forwarder.succeed(old, new, since=T0.timestamp())
    account.rename(old, new)
    hass.config_entries.async_update_entry(made, options={**made.options, CONF_ENTITIES: [new]})
    await hass.async_block_till_done(wait_background_tasks=True)
    await wait(hass, freezer, 310)
    assert account.marks == [(new, 5.0, gone)]


@pytest.mark.parametrize("marked", [False, True])
@pytest.mark.parametrize("another", [False, True])
async def test_removed_and_after_a_restart_taken_out_of_the_selection_it_is_lost(
    hass: HomeAssistant, account: Account, chosen, freezer, another: bool, marked: bool
) -> None:
    """The device is broken and removed, and only later no longer chosen.

    What was saved of it is kept under a name of its own from the restart on: it is
    not to be taken for what has its id by then. Its tag is the one it was.
    """
    freezer.move_to(T0)
    press = "sensor.press"
    registry = er.async_get(hass)
    registry.async_get_or_create("sensor", "test", "press", suggested_object_id="press")
    stood(hass, press, 5, timedelta(hours=1))
    stood(hass, SPEED, 0, timedelta(hours=1))
    account.line = {press, SPEED}
    made = await chosen(press, SPEED)
    await wait(hass, freezer, 60)

    account.down = marked
    registry.async_remove(press)
    hass.states.async_remove(press)
    if another:
        registry.async_get_or_create("sensor", "test", "another", suggested_object_id="press")
        hass.states.async_set(press, "unavailable")
    gone = second()
    await off(hass, made)
    freezer.tick(timedelta(seconds=30))
    await on(hass, made, freezer)
    await wait(hass, freezer, 400 if marked else 60)
    assert account.marks == []
    await select(hass, made, SPEED)
    left = second()
    account.down = False
    await wait(hass, freezer, 400)
    [(tag, value, at)] = account.marks
    assert (tag, value) == (press, 5.0)
    assert (gone if marked else left) - 1 <= at <= left + 1
    account.signs.clear()
    await minutes(hass, freezer, 30)
    assert len(account.marks) == 1
    assert len(account.signs) >= 29


@pytest.mark.parametrize("restarted", [False, True])
async def test_with_the_clock_put_back_a_mark_does_not_outlast_the_device(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, restarted: bool
) -> None:
    """The clock was an hour fast. What waits is stamped with a time that is still to come."""
    account.down = True
    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    if restarted:
        await off(hass, line)
        freezer.move_to(dt_util.utcnow() - timedelta(hours=1))
        await on(hass, line, freezer)
    else:
        await put_back(hass, freezer, timedelta(hours=1))
    await wait(hass, freezer, 130)
    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 130)
    account.down = False
    await wait(hass, freezer, 400 if restarted else 60)
    assert [what for what, _ in account.story(RUNNING)] == [0.0, LOST, 0.0]
    assert account.story(RUNNING)[-1] == (0.0, back)
    assert account.marks[0][2] < back
    assert account.shown(RUNNING) == 0.0
    assert told_as_lost(hass) == []
    await wait(hass, freezer, 7200)
    assert account.shown(RUNNING) == 0.0
    assert len(account.marks) == 1


async def test_one_chosen_again_that_is_gone_is_asked_for_when_the_last_of_it_has_gone(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """It was lost and back while there was no connection, and is lost once more. The first mark goes first:

    then Tag Historian has it as lost, until it is told otherwise by what waits.
    """
    account.down = True
    await lose(hass, RUNNING)
    await wait(hass, freezer, 303)
    await change(hass, RUNNING, "on")
    ran = second()
    await wait(hass, freezer, 60)
    await select(hass, line, SPEED, BOTTLES, HALL)
    await wait(hass, freezer, 60)
    await lose(hass, RUNNING)
    await wait(hass, freezer, 60)
    await select(hass, line, *LINE)
    chosen_again = second()
    await wait(hass, freezer, 600)
    account.down = False
    for _ in range(12):
        await wait(hass, freezer, 10)
    assert account.story(RUNNING)[-2] == (1.0, ran)
    assert account.shown(RUNNING) == LOST
    assert account.story(RUNNING)[-1][1] <= chosen_again + 1
    assert told_as_lost(hass) == [RUNNING]


@pytest.mark.parametrize("back", [30, 600, 1500])
async def test_with_the_clock_put_back_to_before_the_last_reading_one_loss_is_one_mark(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, back: int
) -> None:
    """However long there is no connection. No mark counts before the clock is past that reading."""
    account.down = True
    await wait(hass, freezer, 60)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 5)
    await lose(hass, RUNNING)
    await wait(hass, freezer, 20)
    await put_back(hass, freezer, timedelta(seconds=back))
    made = set()
    for _ in range(60):
        await wait(hass, freezer, 60)
        waiting = [mark.at for mark in line.runtime_data.forwarder._marks]
        assert len(waiting) <= 1
        made.update(waiting)
    assert len(made) <= 2, "not another one at every look"
    account.down = False
    await wait(hass, freezer, 60)
    assert len(account.marks) == 1
    assert account.shown(RUNNING) == LOST
    account.signs.clear()
    await minutes(hass, freezer, 30)
    assert len(account.marks) == 1
    assert len(account.signs) >= 29


@pytest.mark.parametrize("back", [5, 61, 300])
@pytest.mark.parametrize("up", [10, 400])
async def test_taken_out_of_the_selection_just_before_the_clock_is_put_back_it_is_lost(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, up: int, back: int
) -> None:
    """Its last reading is then of a time that is still to come, and a mark of now lies before it."""
    await wait(hass, freezer, up)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 3)
    await select(hass, line, SPEED, BOTTLES, HALL)
    await put_back(hass, freezer, timedelta(seconds=back))
    await wait(hass, freezer, 900)
    assert account.shown(RUNNING) == LOST
    assert told_as_lost(hass) == [RUNNING]
    assert len(account.marks) <= 2


@pytest.mark.parametrize("lost", ["before", "after"])
async def test_with_the_clock_put_back_nobody_waits_until_it_is_that_late_again(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, lost: str
) -> None:
    """It was half an hour fast when Home Assistant started, and until the device was lost or not even that."""
    await wait(hass, freezer, 20)
    if lost == "before":
        await lose(hass, RUNNING)
        await wait(hass, freezer, 60)
    await put_back(hass, freezer, timedelta(minutes=30))
    since = second()
    if lost == "after":
        await wait(hass, freezer, 130)
        since = await lose(hass, RUNNING)
    await wait(hass, freezer, 310 if lost == "after" else 400)
    [(tag, value, at)] = account.marks
    assert (tag, value) == (RUNNING, 0.0)
    assert since <= at <= since + (0 if lost == "after" else 62)


async def test_with_the_clock_put_back_the_last_value_is_the_one_that_was_sent_last(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await wait(hass, freezer, 20)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 60)
    await put_back(hass, freezer, timedelta(minutes=30))
    await change(hass, RUNNING, "off")
    await wait(hass, freezer, 60)
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    assert account.marks == [(RUNNING, 0.0, gone)]


async def test_with_the_clock_put_back_behind_a_mark_it_is_back_when_that_time_has_passed(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Whatever is said of it before then comes before the mark, and it is not said again and again."""
    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await put_back(hass, freezer, timedelta(minutes=30))
    account.settle()
    await change(hass, RUNNING, "off")
    await wait(hass, freezer, 1200)
    assert account.shown(RUNNING) == LOST
    assert len(account.fresh) <= 1
    await wait(hass, freezer, 600)
    assert account.shown(RUNNING) == 0.0
    assert len(account.fresh) <= 2
    assert told_as_lost(hass) == []


@pytest.mark.parametrize("minutes_behind", [2, 5, 30])
async def test_after_a_power_cut_and_a_start_by_a_clock_that_is_behind_the_tag_gets_the_state_it_is_in(
    hass: HomeAssistant,
    account: Account,
    line: MockConfigEntry,
    freezer,
    hass_storage,
    minutes_behind: int,
) -> None:
    """A machine without a clock of its own starts with the time it had last, and asks for it later."""
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "off")
    await wait(hass, freezer, 5)
    assert account.shown(RUNNING) == 0.0
    await crash(hass, line, hass_storage)

    behind = timedelta(minutes=minutes_behind)
    freezer.move_to(dt_util.utcnow() - behind)
    await lose(hass, RUNNING)
    await on(hass, line, freezer)
    await wait(hass, freezer, 10)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 60)
    freezer.tick(behind)
    account.signs.clear()
    right = second()
    await wait(hass, freezer, 130)
    assert account.shown(RUNNING) == 1.0, "it runs, and its tag says that it stands"
    assert [row[1] for row in account.readings if row[0] == RUNNING and row[2] >= right] == [1.0]
    assert account.signs, "and then it is said that all is as it was"


async def test_back_before_a_start_in_an_outage_it_is_back_since_then(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """There is no recorder that says so. It is not back since there is a connection."""
    account.down = True
    gone = await lose(hass, RUNNING)
    await wait(hass, freezer, 900)
    await crash(hass, line, hass_storage)
    freezer.tick(timedelta(seconds=30))
    await change(hass, RUNNING, "on")
    back = second()
    await on(hass, line, freezer, takes=20)
    await wait(hass, freezer, 3 * 3600)
    account.down = False
    await wait(hass, freezer, 200)
    assert account.story(RUNNING)[-2:] == [(LOST, gone), (1.0, back)]


async def test_after_a_power_cut_it_is_not_said_that_a_machine_is_as_it_was_before_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """The recorder does not keep it, and it was in another state before anybody listened."""
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 20)
    await crash(hass, line, hass_storage)
    freezer.tick(timedelta(seconds=60))
    await change(hass, RUNNING, "off")
    stopped = second()
    freezer.tick(timedelta(seconds=5))
    account.signs.clear()
    await on(hass, line, freezer, takes=20)
    await wait(hass, freezer, 120)
    assert account.story(RUNNING)[-1] == (0.0, stopped)
    assert account.signs
    assert min(said_for for _, said_for in account.signs) >= stopped


async def test_after_a_power_cut_with_the_right_time_no_state_goes_twice(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "off")
    await wait(hass, freezer, 5)
    await crash(hass, line, hass_storage)
    await wait(hass, freezer, 20)
    account.settle()
    await lose(hass, RUNNING)
    await on(hass, line, freezer)
    await wait(hass, freezer, 10)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 600)
    assert [row[1] for row in account.fresh if row[0] == RUNNING] == [1.0]


async def test_a_refused_mark_rests_no_longer_for_a_clock_that_was_put_back(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    account.before_a_mark = _refuse
    await lose(hass, RUNNING)
    await wait(hass, freezer, 310)
    account.before_a_mark = None
    await put_back(hass, freezer, timedelta(days=1))
    await wait(hass, freezer, 130)
    assert len(account.marks) == 1


# --------------------------------------------------------------------------
# Whatever happens
# --------------------------------------------------------------------------


@pytest.mark.parametrize("seed", range(int(os.environ.get("NO_LOSS_SEEDS", "40"))))
async def test_whatever_happens_a_tag_ends_as_its_device_is(
    hass: HomeAssistant, started, recorder, freezer, hass_storage, entry, monkeypatch, seed: int
) -> None:
    """Losses, returns, outages, answers that never came, stops, crashes, a buffer that is too small.

    And another selection now and then, and long absences.
    """
    freezer.move_to(T0)
    dice = random.Random(f"loss {seed}")
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", dice.choice([6, 5000]))
    interval = dice.choice([0, 10, 900])
    server = Account()
    devices = {"binary_sensor.a": "off", "binary_sensor.b": "on", "sensor.c": "7"}
    server.line = {"binary_sensor.a", "sensor.c"}
    # What each of them was, from when: a state, or None.
    was: dict[str, list[tuple[float, str | None]]] = {entity_id: [] for entity_id in devices}
    # Of each run: when it began, until when the one before was known to be there,
    # and what was selected.
    runs: list[tuple[float, float, frozenset[str]]] = []
    ended: list[float] = []
    selected = frozenset(devices)
    # Of each time it was said: for when, how much was stored by then, and whether
    # it was known which tags are to be told of.
    said: list[tuple[float, int, bool]] = []
    say = server.async_say_alive

    def report(entity_id: str, value: str | None) -> None:
        now, before = dt_util.utcnow(), hass.states.get(entity_id)
        if value is None and dice.random() < 0.3:
            hass.states.async_remove(entity_id)
        else:
            hass.states.async_set(entity_id, value or dice.choice(["unavailable", "unknown"]))
        if (after := hass.states.get(entity_id)) is before:
            return  # what it says again is no change, and is recorded nowhere
        if after is not None:
            recorder.record(entity_id, after.state, now)
        was[entity_id].append((now.timestamp(), value))

    async def note(at: datetime) -> AliveAnswer | None:
        said.append((at.timestamp(), len(server.stored), bool(forwarder.loss.tags)))
        return await say(at)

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

    async def trouble_with_marks(_readings: list[LostReading]) -> None:
        kind = dice.choice(["ok"] * 6 + ["cut", "error", "busy"])
        if kind == "cut":
            raise TagHistorianConnectionError("cut off")
        if kind == "error":
            raise TagHistorianAnsweredError("answered 500")
        if kind == "busy":
            raise TagHistorianBusyError("busy", retry_after=5)

    async def begin():
        hass.data.pop(f"{DOMAIN}_run", None)
        disk = hass_storage.get(KEY)
        before = dt_util.parse_datetime(disk["data"]["saved_at"]).timestamp() if disk else 0.0
        runs.append((dt_util.utcnow().timestamp(), before, selected))
        entities = [entity_id for entity_id in devices if entity_id in selected]
        forwarder = await started(server, entities=entities, min_interval=interval)
        return forwarder, SignOfLife(hass, entry, forwarder, entities).async_start()

    def step_seconds() -> float:
        return dice.choice([1, 2.5, 20, 90, 280, 330, 900])

    for entity_id, value in devices.items():
        report(entity_id, value)
    freezer.tick(timedelta(seconds=30))
    server.before, server.before_a_mark = trouble, trouble_with_marks
    server.async_say_alive = note
    forwarder, stop = await begin()
    for _ in range(45):
        freezer.tick(timedelta(seconds=step_seconds()))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin()
        step = dice.choice(
            ["lose"] * 4 + ["back"] * 5 + ["quiet"] * 4 + ["down", "up", "up", "stop", "kill"]
        )
        entity_id = dice.choice(list(devices))
        if step == "lose":
            report(entity_id, None)
        elif step == "back":
            if dice.random() < 0.4:
                devices[entity_id] = (
                    str(dice.randrange(100)) if entity_id == "sensor.c" else dice.choice(["on", "off"])
                )
            report(entity_id, devices[entity_id])
        elif step == "quiet":
            await drain(hass, freezer, dice.choice([1, 3, 12, 25]))
        elif step in ("down", "up"):
            server.down = step == "down"
        else:
            stop()
            ended.append(dt_util.utcnow().timestamp())
            if step == "stop":
                await forwarder.async_shutdown()
                if dice.random() < 0.5:
                    # Never none at all: then there is nothing to say anything of.
                    selected = frozenset(e for e in devices if dice.random() < 0.7) or selected
            else:
                while any(t.get_name() == "tag_historian_save" for t in asyncio.all_tasks()):
                    await asyncio.sleep(0)  # what is being written is on the disk a moment later
                kill(forwarder, hass_storage)
            if dice.random() < 0.5:
                freezer.tick(timedelta(seconds=step_seconds()))
                report(entity_id, dice.choice([None, devices[entity_id]]))
            freezer.tick(timedelta(seconds=dice.choice([1, 45, 3600])))
            forwarder, stop = await begin()
        await spin()
    server.before = server.before_a_mark = None
    server.down = False
    await drain(hass, freezer, 60)
    stop()
    now = dt_util.utcnow().timestamp()

    def missing(entity_id: str, at: float) -> float | None:
        """Since when it had had no state at that time, if it had none."""
        since = None
        for when, value in was[entity_id]:
            if when > at:
                break
            since = None if value is not None else since if since is not None else when
        return since

    def quiet(entity_id: str, at: float) -> float | None:
        """Since when nothing was known of it here at that time, if nothing was."""
        index = max(i for i, (began, _, _) in enumerate(runs) if began <= at)
        began, before, chosen = runs[index]
        if entity_id not in chosen:
            return before
        since = missing(entity_id, at)
        return since if since is None or since > began else before

    for entity_id in devices:
        story = server.story(entity_id)
        if all(entity_id in chosen for _, _, chosen in runs):
            # What one measured before it was taken out can be read back when it is chosen again.
            assert [at for _, at in story] == sorted(at for _, at in story), f"{entity_id}: in order"
        for what, at in story:
            if what != LOST:
                continue
            assert entity_id in server.line
            # Without a state then, or not selected, and until nothing had been known of it for five minutes.
            since = quiet(entity_id, at)
            assert since is not None, f"{entity_id} was there at {at}"
            until = min(
                (
                    max(when, began)
                    for when, value in was[entity_id]
                    for began, _, chosen in runs
                    if max(when, began) > at and value is not None and entity_id in chosen
                    and quiet(entity_id, max(when, began)) is None
                ),
                default=now,
            )
            assert until - since >= 299, f"{entity_id} was back after {until - since} seconds"
        since = quiet(entity_id, now)
        if since is None:
            value = state_to_value(hass.states.get(entity_id).state, entity_id.partition(".")[0])
            assert server.shown(entity_id) == value, f"{entity_id} is there"
        elif not story:
            pass  # nothing of it was ever sent, and it has no tag
        elif entity_id in server.line:
            assert server.shown(entity_id) == LOST, f"{entity_id} is gone"
        else:
            assert server.shown(entity_id) != LOST

    # And whenever it was said that all was as it was, that was so: what had been
    # gone for five minutes had been marked. But for the first time ever, which is
    # answered with what is to be marked. And it was never said for a time nobody
    # here was there.
    assert any(known for _, _, known in said)
    for end, (began, _, _) in zip(ended, runs[1:], strict=True):
        assert not [at for at, _, _ in said if end < at < math.floor(began)]
    for at, stored, known in said:
        for entity_id in server.line if known else ():
            since = quiet(entity_id, at)
            if since is None or at - since < 300:
                continue
            told = Account()
            told.stored = server.stored[:stored]
            assert told.shown(entity_id) in (LOST, None), f"{entity_id} at {at}"
