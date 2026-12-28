"""That Home Assistant is there, said while it has nothing to send (sign_of_life.py).

A production line that stands still changes nothing, and what does not change is
not sent. After some minutes Tag Historian could not tell it from a Home
Assistant that had lost its network, and said so. So it is told every minute
that this one is there. What the tests here ask is less whether that is said
than when it is not: before a reading that waits, while Tag Historian has yet to
say what it has, when it has asked to be left alone - and that nothing comes of
it when it does not get through.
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
from unittest.mock import patch

import pytest
from homeassistant.core import CoreState, HomeAssistant, callback
from homeassistant.helpers import issue_registry as ir
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import async_get_stats
from custom_components.tag_historian.api import (
    AliveAnswer,
    TagHistorianAnsweredError,
    TagHistorianAuthError,
    TagHistorianBusyError,
    TagHistorianConnectionError,
    TagHistorianPermissionError,
    TagHistorianUnansweredError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import CONF_ENTITIES
from custom_components.tag_historian.line_protocol import state_to_value
from custom_components.tag_historian.sign_of_life import SignOfLife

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
    account.line = {RUNNING, SPEED}
    stand(hass)
    made = await chosen(*LINE)
    await pass_time(hass, freezer, 3)
    assert len(account.readings) == 4
    account.settle()
    account.signs.clear()
    return made


# --------------------------------------------------------------------------
# While a line stands still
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
async def test_while_a_line_stands_it_is_said_every_minute_and_no_reading_goes(
    hass: HomeAssistant, account: Account, chosen, freezer, now: datetime
) -> None:
    freezer.move_to(now)
    account.line = {RUNNING}
    stand(hass)
    await chosen(*LINE)
    await pass_time(hass, freezer, 3)
    assert len(account.readings) == len(LINE)
    assert len(account.signs) == 1, "right after them: it tells how often, and what of"

    for minute in range(2, 22):
        await pass_time(hass, freezer, 60)
        assert len(account.signs) == minute
        assert account.signs[-1] == (second(), second()), "for now, by the clock the readings have"
    assert len(account.readings) == len(LINE)


async def test_it_is_no_reading_anywhere_here(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    before = _saved(hass_storage)
    await minutes(hass, freezer, 10)
    assert len(account.signs) == 10

    stats = async_get_stats(hass, line.entry_id)
    assert (stats.sent, stats.queued, stats.backfilled) == (4, 0, 0)
    after = _saved(hass_storage)
    assert (after["acked"], after["held"]) == (before["acked"], [])
    assert account.requests == 1


async def test_the_diagnostic_sensor_says_how_many_and_why_not(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await minutes(hass, freezer, 3)
    state = hass.states.get("sensor.tag_historian_readings_sent")
    assert state.state == "4"
    assert state.attributes["signs_of_life"] >= 3
    assert state.attributes["no_sign_of_life_because"] is None
    account.down = True
    await minutes(hass, freezer, 3)
    state = hass.states.get("sensor.tag_historian_readings_sent")
    assert state.attributes["no_sign_of_life_because"] == "down"


async def test_a_line_that_stands_for_a_weekend_does_not_fill_the_disk_here(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """The count moves every minute, and every state written goes to Home Assistant's own recorder."""
    await minutes(hass, freezer, 2)
    written: Counter[str] = Counter()
    hass.bus.async_listen(
        "state_changed", callback(lambda event: written.update([event.data["entity_id"]]))
    )
    account.signs.clear()
    await minutes(hass, freezer, 30)
    assert len(account.signs) == 30
    assert written["sensor.tag_historian_readings_queued"] == 0
    assert written["sensor.tag_historian_readings_dropped"] == 0
    state = hass.states.get("sensor.tag_historian_readings_sent")
    assert "signs_of_life" in state.state_info["unrecorded_attributes"]


@pytest.mark.parametrize(
    ("every", "apart"), [(30, 30), (300, 300), (1, 10), (10**9, 24 * 3600)], ids=str
)
async def test_how_often_is_what_tag_historian_says_and_nothing_that_cannot_be_meant(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, every: int, apart: int
) -> None:
    account.every = every
    await minutes(hass, freezer, 1)  # it is told
    account.signs.clear()
    step = min(every, 10)
    for _ in range(4 * apart // step):
        await pass_time(hass, freezer, step)
        if len(account.signs) == 3:
            break
    came = [at for at, _ in account.signs]
    assert {late - early for early, late in pairwise(came)} == {apart}


# --------------------------------------------------------------------------
# Where there is no line, and in a house that talks
# --------------------------------------------------------------------------


async def test_where_there_is_no_line_it_is_asked_now_and_then_and_a_new_one_is_noticed(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    account.line = None
    await minutes(hass, freezer, 2)
    stats = async_get_stats(hass, line.entry_id)
    said = stats.signs_of_life
    account.signs.clear()
    await minutes(hass, freezer, 60)
    assert [late - early for (early, _), (late, _) in pairwise(account.signs)] == [900] * 3
    assert stats.signs_of_life == said, "it was a question, and nothing came of it"
    assert why_not(hass) == "the account has no production line"

    # And a reading says nothing against that.
    await change(hass, HALL, 20)
    await pass_time(hass, freezer, 3)
    assert why_not(hass) == "the account has no production line"

    account.line = {RUNNING}
    await minutes(hass, freezer, 16)
    account.signs.clear()
    await minutes(hass, freezer, 10)
    assert len(account.signs) == 10
    assert why_not(hass) == ""


@pytest.mark.parametrize("every", [2, 7, 30])
async def test_a_house_that_talks_is_told_of_a_new_line_too(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, every: int
) -> None:
    """There is never a quiet minute. It is said right after a batch, for the moment before what waits."""
    start = second()
    for step in range(3600 // every):
        await pass_time(hass, freezer, every)
        await change(hass, HALL, 10 + (step % 200) / 10)
    came = [at for at, _ in account.signs]
    assert 3 <= len(came) <= 4
    assert all(900 <= late - early <= 960 for early, late in pairwise([start, *came]))
    for at, said_for in account.signs:
        assert at - 11 <= said_for <= at


async def test_what_changed_while_the_last_batch_was_on_its_way_is_not_said_to_be_as_it_was(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    async def meanwhile(_body: str) -> None:
        if second() >= start + 900 and not account.signs:
            freezer.tick(timedelta(seconds=2))
            await change(hass, RUNNING, "on")
            changed.append(second())
            freezer.tick(timedelta(seconds=1))

    start, changed = second(), []
    account.before = meanwhile
    for step in range(100):
        await pass_time(hass, freezer, 12)
        await change(hass, HALL, 10 + step / 10)
        if account.signs:
            break
    assert account.signs == [(changed[0] + 1, changed[0] - 1)]
    await pass_time(hass, freezer, 2)
    assert (RUNNING, 1.0, changed[0]) in account.fresh


async def test_in_a_house_that_talks_none_goes_while_an_old_reading_waits(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, monkeypatch
) -> None:
    """The middle of a backlog is no moment to say that everything there was to send has been sent."""
    monkeypatch.setattr("custom_components.tag_historian.forwarder.MAX_POINTS_PER_REQUEST", 3)
    account.down = True
    for step in range(40):
        await pass_time(hass, freezer, 30)
        await change(hass, HALL, 10 + step / 10)
    account.down = False
    waiting = []
    say = account.async_say_alive

    async def said(at: datetime) -> AliveAnswer | None:
        waiting.append(line.runtime_data.forwarder.stats.queued)
        return await say(at)

    line.runtime_data.client.async_say_alive.side_effect = said
    for step in range(40):
        await pass_time(hass, freezer, 12)
        await change(hass, HALL, 20 + step / 10)
    assert len(account.fresh) > 70
    assert waiting and max(waiting) <= 1


# --------------------------------------------------------------------------
# When it is not said
# --------------------------------------------------------------------------


async def test_back_after_an_outage_it_is_said_as_soon_as_everything_is_sent(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """In a house that talks too, and long before it would be said there again.

    What has not changed meanwhile is in nothing that is sent. Until it is said that
    it is as it was, a machine that stands is one of which nobody knows what it did
    since the connection was back.
    """

    async def talk(rounds: int) -> None:
        for _ in range(rounds):
            await change(hass, HALL, round(float(hass.states.get(HALL).state) + 0.1, 1))
            await pass_time(hass, freezer, 20)

    await talk(60)
    account.down = True
    await talk(24)
    account.down = False
    account.settle()
    account.signs.clear()
    while not account.fresh:
        await talk(1)
    assert len(account.fresh) >= 24
    assert len(account.signs) == 1

    await talk(40)
    assert len(account.signs) == 1, "once, and then again when it would have been said anyway"
    await talk(6)
    assert len(account.signs) == 2


async def test_back_after_an_outage_it_is_said_until_it_is_answered(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Tag Historian is starting, say, and takes readings a while before it takes this. No oftener than ever."""

    async def busy() -> None:
        if second() - back < 150:
            raise TagHistorianBusyError("just started", retry_after=0)

    account.down = True
    for step in range(24):
        await pass_time(hass, freezer, 20)
        await change(hass, HALL, 10 + step / 10)
    account.down = False
    account.settle()
    account.signs.clear()
    account.before_a_sign, back = busy, second()
    for step in range(60):
        await pass_time(hass, freezer, 5)
        await change(hass, HALL, 20 + step / 10)
    came = [at - back for at, _ in account.signs]
    assert 3 <= len(came) <= 4, came
    assert all(60 <= late - early <= 75 for early, late in pairwise(came)), came
    assert 150 <= came[-1] <= 225


async def test_not_before_home_assistant_has_started(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """Nothing it is connected to is there until then."""
    freezer.move_to(T0)
    account.line = {RUNNING}
    hass.set_state(CoreState.starting)
    stand(hass)
    await chosen(*LINE)
    await minutes(hass, freezer, 10)
    assert len(account.readings) == 4, "readings are sent as they come"
    assert account.signs == []
    assert why_not(hass) == "Home Assistant has not started yet"

    hass.set_state(CoreState.running)
    hass.bus.async_fire("homeassistant_started")
    await hass.async_block_till_done(wait_background_tasks=True)
    assert account.signs == [(second(), second())]
    assert why_not(hass) == ""


async def test_not_by_an_entry_that_sends_nothing(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    account.line = {RUNNING}
    await chosen()
    await minutes(hass, freezer, 20)
    assert account.signs == []
    assert why_not(hass) == "no entity is selected"


@pytest.mark.parametrize("entity_id", LINE)
async def test_never_before_a_reading_that_waits(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, entity_id: str
) -> None:
    async def busy(_body: str) -> WriteResult:
        return WriteResult(WriteOutcome.UNAVAILABLE, retry_after=1200, message="soon")

    account.before = busy
    await change(hass, entity_id, "on" if entity_id == RUNNING else 40)
    changed_at = second()
    await minutes(hass, freezer, 15)
    assert (account.fresh, account.signs) == ([], [])
    assert why_not(hass) == "readings are waiting to be sent"
    account.before = None
    await minutes(hass, freezer, 7)
    assert [(tag, stamp) for tag, _, stamp in account.fresh] == [(entity_id, changed_at)]
    assert account.signs and account.signs[0][0] >= changed_at + 1200


async def test_a_signal_of_the_line_that_the_minimum_interval_holds_back_is_not_as_it_was(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """The machine has stopped, and that is told in ten minutes: it is not said to run until then."""
    freezer.move_to(T0)
    account.line = {RUNNING}
    stand(hass)
    await chosen(*LINE, min_interval=600)
    await pass_time(hass, freezer, 3)
    await change(hass, RUNNING, "on")
    changed_at = second()
    await pass_time(hass, freezer, 700)
    assert account.readings[-1] == (RUNNING, 1.0, changed_at)

    await pass_time(hass, freezer, 60)
    account.signs.clear()
    # Something else held back is nothing to the line.
    await change(hass, HALL, 20)
    await pass_time(hass, freezer, 2)
    await change(hass, HALL, 21)
    await minutes(hass, freezer, 3)
    assert len(account.signs) == 3

    await pass_time(hass, freezer, 600)
    await change(hass, RUNNING, "off")
    await pass_time(hass, freezer, 2)
    account.signs.clear()
    await change(hass, RUNNING, "on")
    changed_at = second()
    await minutes(hass, freezer, 9)
    assert account.signs == []
    assert why_not(hass) == "readings are waiting to be sent"
    await minutes(hass, freezer, 3)
    assert account.readings[-1] == (RUNNING, 1.0, changed_at)
    assert len(account.signs) >= 1


@pytest.mark.parametrize(
    ("answer", "waits"),
    [
        (TagHistorianBusyError("429", retry_after=300), 5),
        (TagHistorianBusyError("503", retry_after=35), 1),
        (TagHistorianBusyError("502"), 1),
        (TagHistorianAnsweredError("500"), 1),
        (TagHistorianAnsweredError("400"), 1),
        (TagHistorianAuthError("401"), 1),
        (TagHistorianPermissionError("403"), 1),
        (TagHistorianConnectionError("no answer within 10 seconds"), 1),
        (RuntimeError("nobody foresaw this"), 1),
        (None, 1),
    ],
    ids=str,
)
async def test_whatever_else_is_answered_is_met_in_silence_and_the_next_goes_at_its_time(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, answer, waits: int
) -> None:
    client = line.runtime_data.client
    say = account.async_say_alive
    tried: list[int] = []

    async def refuse(at: datetime) -> AliveAnswer | None:
        tried.append(second())
        if len(tried) > 1:
            return await say(at)
        if answer is not None:
            raise answer
        return None

    client.async_say_alive.side_effect = refuse
    await minutes(hass, freezer, 1)
    assert len(tried) == 1
    assert why_not(hass) == str(answer or "this Tag Historian does not take it")
    stats = async_get_stats(hass, line.entry_id)
    assert (stats.queued, stats.dropped_quota, stats.dropped_inflight, stats.last_error) == (0, 0, 0, "")
    assert ir.async_get(hass).issues == {}
    assert not hass.config_entries.flow.async_progress(), "no new key is asked for because of it"

    # A reading is not held up by it.
    await change(hass, HALL, 21)
    changed_at = second()
    await pass_time(hass, freezer, 2)
    assert account.fresh == [(HALL, 21.0, changed_at)]
    await minutes(hass, freezer, waits + 1)
    assert waits * 60 <= tried[1] - tried[0] <= waits * 60 + 62


async def test_one_that_does_not_know_of_it_is_asked_after_twice_as_long_each_time_up_to_a_day(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    client = line.runtime_data.client
    say = account.async_say_alive
    tried: list[int] = []

    async def not_known(at: datetime) -> AliveAnswer | None:
        tried.append(second())
        return None

    client.async_say_alive.side_effect = not_known
    for _ in range(4 * 24 * 4):
        await pass_time(hass, freezer, 900)
    after = [b - a for a, b in pairwise(tried)]
    assert after == sorted(after)
    assert after[-1] >= 24 * 60 * 60 - 1
    assert len(tried) <= 15, "next to nothing for one that never learns of it"

    # And where there is one that does, as before from its first answer on.
    client.async_say_alive.side_effect = say
    for _ in range(24 * 4 + 1):
        await pass_time(hass, freezer, 900)
    assert why_not(hass) == ""
    account.signs.clear()
    await minutes(hass, freezer, 3)
    assert len(account.signs) == 3


async def test_a_gateway_with_nothing_behind_it_for_a_minute_costs_a_minute(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    client = line.runtime_data.client
    say = account.async_say_alive
    answers = [None]

    async def gateway(at: datetime) -> AliveAnswer | None:
        return answers.pop() if answers else await say(at)

    client.async_say_alive.side_effect = gateway
    await minutes(hass, freezer, 3)
    assert not answers
    assert len(account.signs) == 2


async def test_what_was_known_stays_when_it_is_not_answered(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    account.every = 30
    await minutes(hass, freezer, 1)
    account.down = True
    await minutes(hass, freezer, 10)
    account.signs.clear()
    account.down = False
    for _ in range(10):
        await pass_time(hass, freezer, 30)
    assert len(account.signs) == 10


async def test_with_no_network_it_is_silent_and_nothing_is_said_afterwards_for_that_time(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await minutes(hass, freezer, 2)
    account.signs.clear()
    account.down = True
    await minutes(hass, freezer, 8)
    account.down = False
    back = second()
    await minutes(hass, freezer, 3)
    assert account.signs == [(back + 60 * n, back + 60 * n) for n in (1, 2, 3)]
    assert account.fresh == []
    assert async_get_stats(hass, line.entry_id).last_error == ""


async def test_one_that_got_no_answer_puts_nothing_in_doubt(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """It may have got there or not: nothing has to be asked about before a reading goes."""

    async def cut_off() -> None:
        raise TagHistorianUnansweredError("cut off")

    account.before_a_sign = cut_off
    asked = account.asked
    await minutes(hass, freezer, 1)
    assert len(account.signs) == 1
    account.before_a_sign = None
    await change(hass, RUNNING, "on")
    changed_at = second()
    await pass_time(hass, freezer, 2)
    assert account.fresh == [(RUNNING, 1.0, changed_at)]
    assert account.asked == asked


async def test_with_the_clock_put_back_it_goes_on_as_before(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """An hour ahead, and put right. It is not an hour before the next one."""
    await minutes(hass, freezer, 3)
    freezer.move_to(dt_util.utcnow() - timedelta(hours=1))
    account.signs.clear()
    # Timers go by another clock, which nobody puts back.
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(hours=1, minutes=1))
    await hass.async_block_till_done(wait_background_tasks=True)
    await minutes(hass, freezer, 5)
    assert 4 <= len(account.signs) <= 6
    assert all(at == said_for for at, said_for in account.signs)


# --------------------------------------------------------------------------
# The wire is for the readings
# --------------------------------------------------------------------------


@pytest.fixture
async def on_its_way(hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer):
    """One that is being said, and is answered when this is set."""
    gate, arrived = asyncio.Event(), asyncio.Event()

    async def slow() -> None:
        arrived.set()
        await gate.wait()

    account.before_a_sign = slow
    freezer.tick(timedelta(seconds=60))
    async_fire_time_changed(hass, dt_util.utcnow())
    await arrived.wait()
    account.before_a_sign = None
    yield gate
    gate.set()


async def test_none_is_said_beside_one_that_takes_its_time(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """It is to be said every ten seconds, and the answer takes half a minute."""
    account.every = 10
    await minutes(hass, freezer, 1)
    under_way = most = 0
    answered = asyncio.Event()

    async def slow() -> None:
        nonlocal under_way, most
        under_way += 1
        most = max(most, under_way)
        await answered.wait()
        under_way -= 1

    async def goes_by(seconds: int) -> None:
        freezer.tick(timedelta(seconds=seconds))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin(50)

    account.before_a_sign = slow
    for number in range(200):  # said right after a batch, in a house that talks
        await change(hass, (HALL, BOTTLES)[number % 2], 5120 + number)
        await goes_by(5)
        if under_way:
            break
    for _ in range(6):
        await goes_by(5)
    assert (under_way, most) == (1, 1)
    answered.set()
    await spin(50)
    assert under_way == 0


async def test_a_change_while_it_is_on_its_way_goes_right_after_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, on_its_way
) -> None:
    requests = account.requests
    await change(hass, RUNNING, "on")
    changed_at = second()
    freezer.tick(timedelta(seconds=3))
    async_fire_time_changed(hass, dt_util.utcnow())
    await spin(50)
    assert account.requests == requests, "nothing beside it"

    on_its_way.set()
    await spin(50)
    await pass_time(hass, freezer, 2)
    assert account.fresh == [(RUNNING, 1.0, changed_at)]


async def test_a_stop_while_it_is_on_its_way_waits_for_it_and_sends_what_came_meanwhile(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, on_its_way
) -> None:
    await change(hass, RUNNING, "on")
    unload = hass.async_create_task(hass.config_entries.async_unload(line.entry_id))
    await spin(50)
    assert not unload.done()
    on_its_way.set()
    assert await unload
    assert [value for tag, value, _ in account.fresh if tag == RUNNING] == [1.0]
    assert async_get_stats(hass, line.entry_id).dropped_shutdown == 0


async def test_after_a_crash_none_goes_before_tag_historian_has_said_what_it_has(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    key = f"tag_historian.{line.entry_id}.forwarder"
    await minutes(hass, freezer, 6)
    disk = copy.deepcopy(hass_storage[key])
    assert disk["data"]["clean"] is False
    assert await hass.config_entries.async_unload(line.entry_id)
    await hass.async_block_till_done()
    hass_storage[key] = disk

    account.cannot_tell = TagHistorianConnectionError("a gateway in front of it")
    account.signs.clear()
    assert await hass.config_entries.async_setup(line.entry_id)
    await hass.async_block_till_done()
    await minutes(hass, freezer, 5)
    assert account.signs == []
    assert why_not(hass) == "the forwarder is not done with what came before"
    account.cannot_tell = None
    await minutes(hass, freezer, 3)
    assert account.signs[-1] == (second(), second())


async def test_what_earlier_runs_left_goes_before_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """Each run's part goes by itself. That the first has been taken is no turn for anything else."""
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
    stored = []
    say = account.async_say_alive

    async def said(at: datetime) -> AliveAnswer | None:
        stored.append(len(account.fresh))
        return await say(at)

    line.runtime_data.client.async_say_alive.side_effect = said
    await minutes(hass, freezer, 4)
    assert len(account.fresh) == left
    assert stored and set(stored) == {left}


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
    account.settle()
    missed(hass, recorder, freezer, BOTTLES, 5121)
    changed_at = second()
    missed(hass, recorder, freezer, BOTTLES, 5122)
    freezer.tick(timedelta(seconds=5))
    account.signs.clear()
    assert await hass.config_entries.async_setup(line.entry_id)
    for _ in range(5):
        freezer.tick(timedelta(seconds=60))
        async_fire_time_changed(hass, dt_util.utcnow())
        await spin()
    assert (account.fresh, account.signs) == ([], [])
    assert why_not(hass) == "the forwarder is not done with what came before"
    gate.set()
    await minutes(hass, freezer, 3)
    assert account.fresh == [(BOTTLES, 5121.0, changed_at), (BOTTLES, 5122.0, changed_at + 20)]
    assert account.signs[-1] == (second(), second())


async def test_an_entry_that_is_reloaded_says_it_at_once_and_one_that_is_gone_no_more(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    """A selection has been changed: what the line goes by may have been, too."""
    await pass_time(hass, freezer, 20)
    hass.config_entries.async_update_entry(line, options={**line.options, CONF_ENTITIES: [RUNNING]})
    await hass.async_block_till_done(wait_background_tasks=True)
    await pass_time(hass, freezer, 2)
    assert len(account.signs) == 1

    assert await hass.config_entries.async_unload(line.entry_id)
    account.signs.clear()
    with patch.object(SignOfLife, "_look") as looked:
        await minutes(hass, freezer, 20)
    assert account.signs == []
    looked.assert_not_called()


async def test_a_tag_historian_that_cannot_be_reached_at_the_start_hears_it_when_it_can(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    account.line = {RUNNING}
    account.down = True
    stand(hass)
    await chosen(*LINE)
    await minutes(hass, freezer, 5)
    account.down = False
    await minutes(hass, freezer, 20)
    assert len(account.readings) == 4
    assert len(account.signs) > 10
    assert account.signs[-1] == (second(), second())


# --------------------------------------------------------------------------
# Whatever happens
# --------------------------------------------------------------------------


@pytest.mark.parametrize("seed", range(int(os.environ.get("NO_LOSS_SEEDS", "40"))))
async def test_whatever_happens_every_reading_goes_once_and_every_tag_was_as_it_was_said_to_be(
    hass: HomeAssistant, started, recorder, freezer, hass_storage, entry, seed: int
) -> None:
    """Changes, quiet hours, outages, answers that never came, stops, crashes, lines that come and go."""
    freezer.move_to(T0)
    dice = random.Random(f"sign of life {seed}")
    server = Account()
    count, on = 100, False
    entities = [RUNNING, BOTTLES]
    # Of each sign: until when every tag was said to be as it was, and how much
    # was stored by then.
    said: list[tuple[float, int]] = []
    say = server.async_say_alive

    async def note(at: datetime) -> AliveAnswer | None:
        # For now - or for the second before the first of what waits, all of it.
        until = at.timestamp() + (0 if at == dt_util.utcnow() else 0.999999)
        said.append((until, len(server.readings)))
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

    async def trouble_with_it() -> None:
        if (kind := dice.choice(["ok"] * 8 + ["lost", "busy"])) != "ok":
            raise TagHistorianBusyError(kind, retry_after=5 if kind == "busy" else 0)

    async def begin():
        forwarder = await started(server, entities=entities)
        return forwarder, SignOfLife(hass, entry, forwarder, entities).async_start()

    server.before, server.before_a_sign = trouble, trouble_with_it
    server.line, server.async_say_alive = set(entities), note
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
            count += 1
            await put(hass, recorder, freezer, BOTTLES, count, dice.choice([1, 2, 20, 90]))
        elif step == "quiet":
            await drain(hass, freezer, dice.choice([1, 3, 8, 30]))
        elif step in ("down", "up"):
            server.down = step == "down"
        elif step == "line":
            server.line = set(entities) if dice.random() < 0.8 else None
        elif step == "lose":
            entity_id = dice.choice(entities)
            if hass.states.get(entity_id) is not None:
                await put(hass, recorder, freezer, entity_id, "unavailable", 3)
        else:
            stop()
            if step == "stop":
                await forwarder.async_shutdown()
            else:
                kill(forwarder, hass_storage)
            if dice.random() < 0.5:
                for entity_id in entities:
                    hass.states.async_remove(entity_id)
            for _ in range(dice.randrange(3)):
                count += 1
                missed(hass, recorder, freezer, BOTTLES, count, dice.choice([2, 90]))
            freezer.tick(timedelta(seconds=dice.choice([1, 45])))
            forwarder, stop = await begin()
            await spin()
    server.before = server.before_a_sign = None
    server.down = False
    await drain(hass, freezer, 60)
    stop()
    assert (forwarder.stats.dropped_quota, forwarder.stats.dropped_inflight) == (0, 0)
    assert (forwarder.stats.queued, forwarder.stats.gaps_not_read) == (0, 0)

    made: dict[str, list[tuple[float, float]]] = {}
    for entity_id in entities:
        made[entity_id] = [
            (state.last_updated.timestamp(), value)
            for state in recorder.states.get(entity_id, [])
            if (value := state_to_value(state.state, entity_id.partition(".")[0])) is not None
        ]
        got = [(stamp, value) for tag, value, stamp in server.readings if tag == entity_id]
        assert got == [(int(at), value) for at, value in made[entity_id]], "every one, once, in order"

    assert len(said) >= 3
    for until, stored in said:
        for entity_id in entities:
            given = [
                (stamp, value) for tag, value, stamp in server.readings[:stored] if tag == entity_id
            ]
            was = [(int(at), value) for at, value in made[entity_id] if at <= until]
            assert given[-1:] == was[-1:], f"{entity_id} was not as it was said to be at {until}"
