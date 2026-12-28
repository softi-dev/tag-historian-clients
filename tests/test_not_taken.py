"""What Tag Historian did not take of a machine's state, and what is said until it has.

Home Assistant says every minute that each entity is as it was last sent
(sign_of_life.py). That is not so of one whose last reading was refused and is
not sent again: stamped by a clock that was ahead, or let go of. Its tag stands
at what was before. A machine that stopped just then would run until it changes
the next time, and be said to with every sign.

So its state goes once more as soon as it can be taken, and until it is there
nothing is said (stands.py).
"""

# ruff: noqa: F811
from __future__ import annotations

import json
import os
import random
from datetime import datetime, timedelta
from itertools import pairwise

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util
from homeassistant.util.async_ import get_scheduled_timer_handles
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.tag_historian import async_get_stats
from custom_components.tag_historian.api import (
    AliveAnswer,
    LostReading,
    TagHistorianAnsweredError,
    WriteOutcome,
    WriteResult,
)

from .test_loss import crash, lose, off, on, told_as_lost, wait
from .test_persistence import T0, _saved
from .test_present_state import (  # noqa: F401 - the fixtures are used by name
    LOST,
    Account,
    account,
    chosen,
    pass_time,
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

HOUR = timedelta(hours=1)


def lacks(entity_id: str) -> str:
    return f"Tag Historian does not have the present state of {entity_id}"


class Clock:
    """Tag Historian's own. Nothing that is stamped more than ten minutes ahead of it is taken."""

    def __init__(self, account: Account, freezer) -> None:
        self._freezer = freezer
        self.ahead = timedelta(0)
        account.before = self._readings
        account.before_a_mark = self._marks
        self._say = account.async_say_alive
        self.signs_refused = 0

    @property
    def latest(self) -> int:
        return int((dt_util.utcnow() - self.ahead).timestamp()) + 600

    async def _readings(self, body: str) -> WriteResult | None:
        rows = body.splitlines()
        late = [row for row in rows if int(row.rsplit(" ", 1)[1]) > self.latest]
        if not late:
            return None
        assert len(late) == len(rows), "a test of a batch that is refused as a whole"
        return WriteResult(
            WriteOutcome.ALL_AHEAD, refused_ahead=len(late), ahead_after=self.latest, message="ahead"
        )

    async def _marks(self, marks: list[LostReading]) -> set[int]:
        return {index for index, mark in enumerate(marks) if mark.at > self.latest}

    async def say(self, at: datetime):
        if at.timestamp() > self.latest:
            self.signs_refused += 1
            raise TagHistorianAnsweredError("ahead")
        return await self._say(at)

    def jumps(self, hass: HomeAssistant, by: timedelta) -> None:
        """Home Assistant's clock is set, and Tag Historian's goes on as it was.

        Timers go by another one, which nobody sets. Here it goes with this one.
        """
        self._freezer.move_to(dt_util.utcnow() + by)
        self.ahead += by
        for timer in get_scheduled_timer_handles(hass.loop):
            timer._when += by.total_seconds()

    def is_put_right(self, hass: HomeAssistant) -> None:
        self.jumps(hass, -self.ahead)


@pytest.fixture
async def clock(account: Account, line: MockConfigEntry, freezer) -> Clock:
    its = Clock(account, freezer)
    line.runtime_data.client.async_say_alive.side_effect = its.say
    return its


@pytest.mark.parametrize("ahead", [timedelta(minutes=11), HOUR, timedelta(days=365)], ids=str)
async def test_what_stopped_while_the_clock_was_ahead_is_said_when_it_is_right(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer, ahead: timedelta
) -> None:
    """A virtual machine whose hardware clock has local time, until the network has put it right."""
    await change(hass, RUNNING, "on")
    ran = second()
    await wait(hass, freezer, 130)
    clock.jumps(hass, ahead)
    await wait(hass, freezer, 10)
    await change(hass, RUNNING, "off")
    await wait(hass, freezer, 100)
    assert account.story(RUNNING)[-1] == (1.0, ran), "refused, and not sent again as it was"
    account.signs.clear()

    clock.is_put_right(hass)
    right = second()
    await wait(hass, freezer, 180)
    value, at = account.story(RUNNING)[-1]
    assert value == 0.0
    assert right <= at <= right + 70
    assert account.signs, "and all is as it was from then on"
    assert min(said_for for _, said_for in account.signs) >= at
    assert len(account.story(RUNNING)) == 3, "once"


@pytest.mark.parametrize("then", ["off", "lost", "off and lost", "restart"])
async def test_what_was_taken_from_a_clock_a_little_ahead_is_not_the_last_word_when_its_time_comes(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer, then: str
) -> None:
    """Of a tag that counts which has the latest time. That it ran is stamped five minutes from now, when it stood again."""
    clock.jumps(hass, timedelta(minutes=5))
    await change(hass, RUNNING, "on")
    ahead = second()
    await wait(hass, freezer, 20)
    assert account.story(RUNNING)[-1] == (1.0, ahead)
    clock.is_put_right(hass)
    await wait(hass, freezer, 30)
    if then == "off and lost":
        await change(hass, RUNNING, "off")
        await wait(hass, freezer, 20)
    if "lost" in then:
        await lose(hass, RUNNING)
        await wait(hass, freezer, 900)
        assert account.shown(RUNNING) == LOST
        await change(hass, RUNNING, "off")
        await wait(hass, freezer, 60)
        assert account.shown(RUNNING) == 0.0
        return
    await change(hass, RUNNING, "off")
    if then == "restart":
        await wait(hass, freezer, 40)
        await off(hass, line)
        await on(hass, line, freezer)
        line.runtime_data.client.async_say_alive.side_effect = clock.say
    while second() < ahead + 70:
        await wait(hass, freezer, 10)
    assert account.shown(RUNNING) == 0.0
    account.signs.clear()
    sent = len(account.readings)
    await minutes(hass, freezer, 20)
    assert account.shown(RUNNING) == 0.0
    assert len(account.readings) == sent, "once"
    assert len(account.signs) >= 19


async def test_while_the_clock_is_wrong_it_is_tried_ever_more_seldom_and_nothing_is_said(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer
) -> None:
    clock.jumps(hass, HOUR)
    await change(hass, RUNNING, "on")
    account.signs.clear()
    asked = account.requests
    await wait(hass, freezer, 12 * 3600)
    assert account.signs == []
    assert clock.signs_refused == 0, "it knows without asking"
    assert 45 <= account.requests - asked <= 60, "four an hour"
    assert why_not(hass) == lacks(RUNNING)


@pytest.mark.parametrize("then", ["a word", "marked already", "a meter", "a meter taken away"])
async def test_one_there_is_nothing_more_to_say_of_keeps_nobody_from_saying_the_rest(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer, then: str
) -> None:
    """Its last reading was refused, and it has no other: the line would not be known until it has."""
    of = BOTTLES if then.startswith("a meter") else RUNNING
    account.line |= {of}
    await minutes(hass, freezer, 3)
    if then == "marked already":
        await lose(hass, of)
        await wait(hass, freezer, 400)
        assert account.shown(of) == LOST
    clock.jumps(hass, timedelta(minutes=30))
    await change(hass, of, 5121 if then.startswith("a meter") else "on")
    await wait(hass, freezer, 20)
    if then == "a meter taken away":
        # It does not say any more that it was one.
        hass.states.async_remove(of)
        await hass.async_block_till_done()
    else:
        await change(hass, of, "starting" if then == "a word" else "unavailable")
    await wait(hass, freezer, 20)
    clock.is_put_right(hass)
    await wait(hass, freezer, 120)
    account.signs.clear()
    await minutes(hass, freezer, 20)
    assert len(account.signs) >= 18
    assert why_not(hass) == ""


async def test_back_with_a_word_for_a_state_it_keeps_nobody_either(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer
) -> None:
    await lose(hass, RUNNING)
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "starting")
    account.signs.clear()
    await minutes(hass, freezer, 20)
    assert len(account.signs) >= 19
    assert account.shown(RUNNING) == LOST


async def test_what_is_not_known_of_a_tag_is_not_known_after_a_restart_either(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, hass_storage
) -> None:
    """Killed, and started by a clock that is behind: the tag stands at a reading that nobody here knows.

    Nor does the run after that one. It has no more to go by than what was saved.
    """
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 400)
    await change(hass, RUNNING, "off")
    await wait(hass, freezer, 5)
    await crash(hass, line, hass_storage)
    behind = timedelta(minutes=30)
    freezer.move_to(dt_util.utcnow() - behind)
    await lose(hass, RUNNING)
    await on(hass, line, freezer)
    await wait(hass, freezer, 10)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 300)
    await off(hass, line)
    json.dumps(_saved(hass_storage), allow_nan=False)
    freezer.tick(behind)
    await on(hass, line, freezer)
    await wait(hass, freezer, 130)
    assert account.shown(RUNNING) == 1.0


async def test_what_no_line_goes_by_is_as_it_was(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer
) -> None:
    """It is refused and counted, and stands in nobody's way. The state it is in goes once when the clock is right.

    That of one of them, and when it has been taken that of the other.
    """
    clock.jumps(hass, HOUR)
    await change(hass, HALL, 25)
    await change(hass, BOTTLES, 5121)
    await wait(hass, freezer, 60)
    asked = account.requests
    clock.is_put_right(hass)
    account.signs.clear()
    settled = len(account.fresh)
    await minutes(hass, freezer, 30)
    assert account.requests == asked + 2
    assert sorted(row[:2] for row in account.fresh[settled:]) == [(BOTTLES, 5121.0), (HALL, 25.0)]
    assert len(account.signs) >= 26, "but for the minutes in which something was sent"


async def test_one_that_changes_again_needs_nothing(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer
) -> None:
    clock.jumps(hass, HOUR)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 5)
    clock.is_put_right(hass)
    await change(hass, RUNNING, "off")
    stopped = second()
    await wait(hass, freezer, 300)
    assert account.story(RUNNING)[-1] == (0.0, stopped)
    assert len(account.fresh) == 1
    assert account.signs


@pytest.mark.parametrize("how", ["reload", "restart", "crash"])
async def test_it_is_known_after_a_restart(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer, hass_storage, how: str
) -> None:
    """The clock is put right while Home Assistant is off, and the entity is there with the state it had."""
    clock.jumps(hass, HOUR)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 100)
    if how == "crash":
        await crash(hass, line, hass_storage)
    else:
        await off(hass, line)
    clock.ahead = timedelta(0)
    freezer.move_to(dt_util.utcnow() - HOUR)
    account.signs.clear()
    if how == "reload":
        assert await hass.config_entries.async_setup(line.entry_id)
        await hass.async_block_till_done(wait_background_tasks=True)
    else:
        await on(hass, line, freezer)
    line.runtime_data.client.async_say_alive.side_effect = clock.say
    back = second()
    await wait(hass, freezer, 200)
    value, at = account.story(RUNNING)[-1]
    assert value == 1.0
    assert back <= at <= back + 70
    assert account.signs
    assert min(said_for for _, said_for in account.signs) >= at


async def test_lost_as_well_the_mark_says_it(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer
) -> None:
    clock.jumps(hass, HOUR)
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 30)
    await lose(hass, RUNNING)
    clock.is_put_right(hass)
    account.signs.clear()
    await wait(hass, freezer, 600)
    assert account.shown(RUNNING) == LOST
    assert told_as_lost(hass) == [RUNNING]
    assert len(account.marks) == 1
    assert account.signs, "what the machine does is not known, and that has been told"
    assert min(said_for for _, said_for in account.signs) >= account.marks[0][2]
    await change(hass, RUNNING, "off")
    back = second()
    await wait(hass, freezer, 60)
    assert account.story(RUNNING)[-1] == (0.0, back)


@pytest.mark.parametrize("outcome", [WriteOutcome.REJECTED, WriteOutcome.FORBIDDEN], ids=str)
async def test_one_in_a_batch_that_was_let_go_of_is_not_said_to_be_as_it_was(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, outcome: WriteOutcome
) -> None:
    """What cannot be taken is not tried for ever: with the next change it is known again."""
    tries = []

    async def refuse(body: str) -> WriteResult | None:
        if "=filler_running" not in body:
            return None
        tries.append(second())
        return WriteResult(outcome, message="no")

    account.before = refuse
    await change(hass, RUNNING, "on")
    await wait(hass, freezer, 20)
    account.signs.clear()
    await minutes(hass, freezer, 45)
    assert account.signs == []
    assert len(tries) <= 7, "ever more seldom, or not at all"
    account.before = None
    await change(hass, RUNNING, "off")
    stopped = second()
    await wait(hass, freezer, 90)
    assert account.story(RUNNING)[-1] == (0.0, stopped)
    assert account.signs
    assert async_get_stats(hass, line.entry_id).no_sign_of_life == ""


async def test_what_a_full_buffer_let_go_of_over_the_allowance_is_said_when_there_is_room(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, freezer, monkeypatch
) -> None:
    """The day's readings are used up, the machine stops, and the house goes on talking until midnight."""
    monkeypatch.setattr("custom_components.tag_historian.forwarder.MAX_QUEUE_LENGTH", 20)

    async def spent(_body: str) -> WriteResult:
        return WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=1200, message="spent")

    await change(hass, RUNNING, "on")
    ran = second()
    await wait(hass, freezer, 60)
    account.before = spent
    await change(hass, RUNNING, "off")
    for step in range(40):
        await change(hass, HALL, 10 + step / 10)
        await wait(hass, freezer, 20)
    account.before = None
    account.signs.clear()
    assert account.story(RUNNING)[-1] == (1.0, ran)
    await wait(hass, freezer, 1300)
    value, at = account.story(RUNNING)[-1]
    assert value == 0.0
    assert account.signs
    assert min(said_for for _, said_for in account.signs) >= at


@pytest.mark.parametrize("seed", range(int(os.environ.get("NO_LOSS_SEEDS", "40"))))
async def test_whatever_happens_what_is_said_is_so(
    hass: HomeAssistant, account: Account, chosen, freezer, monkeypatch, seed: int
) -> None:
    """Whenever it is said that all is as it was, each tag stands at what its entity is.

    Whatever the clock does, whatever is refused, evicted or lost, over reloads
    and outages. Of one without a state it says nothing, until it is marked. And
    when all is well again it is said, within the longest that anything rests.

    A clock that is set back says nothing of now. Tag Historian goes by no sign
    of it before it has come as far as it was, less six minutes.
    """
    dice = random.Random(f"not taken {seed}")
    monkeypatch.setattr(
        "custom_components.tag_historian.forwarder.MAX_QUEUE_LENGTH", dice.choice([5, 5000])
    )
    freezer.move_to(T0)
    account.line = {RUNNING, SPEED}
    stand(hass)
    interval = dice.choice([0, 10, 120])
    made = await chosen(*LINE, min_interval=interval)
    await wait(hass, freezer, 10)
    clock = Clock(account, freezer)
    client = made.runtime_data.client
    # What each was, as it happened: (when, by the clock of then, and what it was).
    was = {RUNNING: [(0.0, 0.0)], SPEED: [(0.0, 0.0)]}
    said = 0
    wrong: list[str] = []
    refuses: list[WriteResult] = []
    spent = False
    got_to = 0

    def comes_to(at: int) -> None:
        nonlocal got_to
        got_to = max(got_to, min(at, clock.latest - 600))

    def stands_at(tag: str, at: int) -> float | str | None:
        """What Tag Historian has for that time: the latest there is up to then, and of one second the last that came."""
        rows = [(when, number, what) for number, (what, when) in enumerate(account.story(tag)) if when <= at]
        return max(rows)[2] if rows else None

    async def say(at: datetime) -> AliveAnswer | None:
        nonlocal said
        known = bool(made.runtime_data.forwarder.loss.tags)
        answer = await clock.say(at)
        known &= at.timestamp() >= got_to - 360
        comes_to(int(at.timestamp()))
        for tag, states in was.items() if known else ():
            if interval and states[-1][0] > at.timestamp() - interval:
                continue  # it may have been in a state for less than what is told apart
            is_now = next(what for when, what in reversed(states) if int(when) <= int(at.timestamp()))
            if is_now is not None and (stands := stands_at(tag, int(at.timestamp()))) != is_now:
                wrong.append(f"{tag} is {is_now} at {at:%H:%M:%S} and stands at {stands}")
        said += 1
        return answer

    async def readings(body: str) -> WriteResult | None:
        rows = body.splitlines()
        if spent:
            return WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=300, message="spent")
        if refuses:
            return refuses.pop()
        late = [row for row in rows if int(row.rsplit(" ", 1)[1]) > clock.latest]
        for row in rows:
            if row not in late:
                account.stored.append(row)
                comes_to(int(row.rsplit(" ", 1)[1]))
        if not late:
            return WriteResult(WriteOutcome.OK)
        return WriteResult(
            WriteOutcome.ALL_AHEAD if len(late) == len(rows) else WriteOutcome.PARTIAL_REFUSED,
            refused_ahead=len(late), ahead_after=clock.latest, message="ahead",
        )

    account.before = readings
    client.async_say_alive.side_effect = say

    async def becomes(entity_id: str, value: float | None) -> None:
        state = {None: "unavailable"}.get(value, value)
        if entity_id == RUNNING and value is not None:
            state = "on" if value else "off"
        if hass.states.get(entity_id).state == str(state):
            return
        was[entity_id].append((dt_util.utcnow().timestamp(), value))
        await change(hass, entity_id, state)

    def clock_moves(by: timedelta) -> None:
        clock.jumps(hass, by)
        now = dt_util.utcnow().timestamp()
        for tag, states in was.items():
            was[tag] = [(min(when, now), what) for when, what in states]

    for _ in range(60):
        step = dice.choice(
            ["changes"] * 6 + ["talks"] * 3 + ["lost", "clock", "clock", "down", "refused", "spent", "reload"]
        )
        entity_id = dice.choice([RUNNING, SPEED])
        if step == "changes":
            await becomes(entity_id, float(dice.choice([0, 1])))
        elif step == "talks":
            for _ in range(dice.choice([1, 8])):
                await change(hass, HALL, dice.randrange(100))
                await wait(hass, freezer, dice.choice([1, 20]))
        elif step == "lost":
            await becomes(entity_id, None)
        elif step == "clock":
            off_by = dice.choice([1, 5, 9, 11, 60]) * dice.choice([1, 1, -1])
            clock_moves(-clock.ahead or timedelta(minutes=off_by))
        elif step == "down":
            account.down = not account.down
        elif step == "refused":
            kind = dice.choice([WriteOutcome.REJECTED, WriteOutcome.FORBIDDEN])
            refuses.append(WriteResult(kind, message="no"))
        elif step == "spent":
            spent = not spent
        else:
            await off(hass, made)
            await wait(hass, freezer, dice.choice([1, 40, 400]))
            assert await hass.config_entries.async_setup(made.entry_id)
            await hass.async_block_till_done(wait_background_tasks=True)
        await wait(hass, freezer, dice.choice([1, 5, 30, 70, 200, 700]))

    refuses.clear()
    spent = account.down = False
    clock_moves(-clock.ahead)
    for value in (0.0, 1.0):
        # One that was refused for what is in it is not sent before it changes.
        for entity_id in was:
            await becomes(entity_id, value)
        await wait(hass, freezer, 10)
    said = 0
    await wait(hass, freezer, 1800)
    assert not wrong, "\n".join(wrong)
    assert said > 5, why_not(hass)
    assert account.shown(RUNNING) == account.shown(SPEED) == 1.0


async def test_nothing_of_it_is_kept_when_all_is_taken(
    hass: HomeAssistant, account: Account, line: MockConfigEntry, clock: Clock, freezer, hass_storage
) -> None:
    clock.jumps(hass, HOUR)
    await change(hass, SPEED, 12.5)
    await wait(hass, freezer, 100)
    saved = _saved(hass_storage)["loss"]
    assert {row[0]: row[2] for row in saved["told"]} == {RUNNING: 0.0, SPEED: 0.0}
    assert saved["unsaid"] == [[SPEED, True]]
    clock.is_put_right(hass)
    await wait(hass, freezer, 400)
    saved = _saved(hass_storage)["loss"]
    assert {row[0]: row[2] for row in saved["told"]} == {RUNNING: 0.0, SPEED: 12.5}
    assert saved["unsaid"] == []
    came = [at for at, _ in account.signs]
    assert all(late > early for early, late in pairwise(came))
    await pass_time(hass, freezer, 1)
