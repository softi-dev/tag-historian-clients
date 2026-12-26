"""A sign of life while a production line stands still.

Home Assistant says nothing of a state that stays, and what does not change is
not sent. A production line that stands still sends nothing at all, and to Tag
Historian that looks the same as a Home Assistant that has lost its power or its
network: after some minutes it no longer knows whether the machines stand, and
says so.

So when nothing has gone out for a minute, the state ONE of the selected
entities is in is sent once more, with the present time. It says that Home
Assistant is there, is heard, and still holds that state - and it has to be
true. The rest of this file is about that.

ONLY WHERE THERE IS A LINE. A line has to know within minutes. Everything else
in Tag Historian goes by how long this Home Assistant usually rests, which it
learns, and that is hours for a house with few entities. If something were said
again every minute, it would learn that it never rests. Then, on the first night
one of the devices is unavailable and nothing is said again (below), it would
tell the owner after half an hour that Home Assistant has stopped sending, and
do so several times before the morning. So Tag Historian is asked whether the
account has a line, before the first time and again every now and then, and
where there is none, a house at night is as quiet as it is.

WHICH ENTITY. It is said of now, and nobody has looked just now. So it is one
that stays as it is until something is done to it (:func:`rank`), and the best
there is of these:

1. what Home Assistant keeps itself, a helper or an automation or the sun:
   there is no device behind it that could have gone;
2. an on/off signal, a switch or a machine that runs or does not. Not a door, a
   window, motion, smoke or a leak: those run on a battery, and one that has
   died stays "closed" until Home Assistant notices;
3. a signal written as a number: a sensor without a unit, at 0 or 1;
4. what is exactly nothing while nothing runs: 0 W, 0 A, 0 m/min.

Never a temperature, a level or anything else that is measured: one read an
hour ago says little about now. And never a meter or a piece counter: what it
counted since its last reading would seem to have come after this one. Where
none of the selected entities is any of these, nothing is said again. Among
equals it is the one Home Assistant has heard from last, and then the same one
for as long as it will do.

NEVER ONE WITH AN ALARM on it that somebody has made: "No data for" is there to
say when the tag goes quiet and would never say it again, and "Stuck at one
value" would go off. Tag Historian is asked for them before the first time, and
again every now and then.

AND NOTHING WHILE AN ENTITY IS LOST. Tag Historian goes on with the last value
of every tag for as long as it hears from this Home Assistant. A machine whose
signal has become unavailable would run on through the night for it, only
because another entity was said again. So while any entity it has readings of is
unavailable, unknown or gone, nothing is said again, and it is as it was: some
minutes later Tag Historian no longer knows.

The same where Home Assistant has stopped hearing from one and has not noticed.
``State.last_reported`` moves when an integration writes a state, the same one
again too. That tells something only when it moves: many integrations write a
state when it changes and never else, so its age alone proves nothing, and is
not held against anybody. But one that kept saying the same and has stopped
doing so is taken to be lost (:class:`Reports`).

WHAT IT IS NOT: a reading that was made then. It is not queued, not saved, and
not sent later when it did not get through, so a Home Assistant without a
network is silent, as it should be. It moves no watermark and none of the
counters of readings, and raises and clears no card. It never goes before a
reading of the same entity that waits (:meth:`StateForwarder.stands`), and in a
silence not while any waits. Nor beside a batch, before Tag Historian has said
what it already has, or while it has asked to be left alone
(:attr:`StateForwarder.wire_free`).

WHAT IT COSTS. Tag Historian counts it like any reading. One a minute at most,
and at most ALLOWANCE_SHARE of what the account may send in a day, as read from
it (``GET /api/usage/limits``); none when little of the day's allowance is left.
And never sooner than two minimum intervals after what went out last, so that
the "at most" of the review screen holds with it.

AND IT IS KEPT UP. Tag Historian learns how often each tag is heard, and tells
its owner when one goes quiet while the others do not. A tag said again every
minute of the night would be that one in the morning, when the line runs and has
its other signals to say. So one that has been said again is heard every
KEPT_UP_SECONDS at the least from then on, also while the house talks: as long
as its state is one that can be said again, and it has not changed by itself
meanwhile. It goes right after a batch, when Tag Historian has just heard from
this Home Assistant as it is, so it does so while another entity is lost as
well: it makes nothing last longer. A house in which there never is a quiet
minute sends none at all.
"""

from __future__ import annotations

from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import CALLBACK_TYPE, HassJob, HomeAssistant, State, callback
from homeassistant.helpers.event import async_call_later
from homeassistant.util import dt as dt_util

from .api import (
    TagHistorianAnsweredError,
    TagHistorianAuthError,
    TagHistorianClient,
    TagHistorianPermissionError,
    WriteOutcome,
    WriteResult,
)
from .const import LOGGER
from .history import METER_STATE_CLASSES
from .line_protocol import is_missing_state, tag_name_for_entity

if TYPE_CHECKING:
    from .coordinator import QuotaCoordinator
    from .forwarder import StateForwarder

# How long nothing has gone out for before one is said again. Tag Historian
# takes a source that has been quiet for some minutes for one it no longer
# hears; this leaves room for a few that did not get through.
SILENCE_SECONDS = 60
# The most of a day's readings that go to this, and what has to be left of them.
ALLOWANCE_SHARE = 0.05
ALLOWANCE_LEFT = 0.1
# How far apart one that has been said again is heard at most. Tag Historian
# waits for half an hour at the least before it calls a tag silent.
KEPT_UP_SECONDS = 20 * 60
# How many are kept up at most. One, nearly always: another only when none of
# them will do.
KEPT_UP_MOST = 5
# How old the answers may be to whether there is a line and which tags have an
# alarm, and how long nothing is tried after an answer that will be the same the
# next time.
ASKED_SECONDS = 15 * 60
REFUSED_SECONDS = 15 * 60
# When one that kept saying the same is taken to have stopped: it was heard to
# do so this many times, and has now been quiet for this many times the longest
# it was quiet in between - and for this long at the least.
REPORTS_ENOUGH = 5
REPORTS_FACTOR = 3
REPORTS_SILENT_SECONDS = 5 * 60

# Kept by Home Assistant itself. Not its counters: what counts is left alone.
OWN_DOMAINS = frozenset({"automation", "input_boolean", "input_number", "script", "sun"})
# Switched by somebody, and as they were left until somebody switches them again.
SWITCHED_DOMAINS = frozenset({"fan", "humidifier", "light", "siren", "switch"})
# The binary sensors that are a machine's or an appliance's own signal.
SIGNAL_CLASSES = frozenset({"", "plug", "power", "problem", "running"})
# What is nothing, and stays so, while nothing runs.
RESTING_CLASSES = frozenset(
    {
        "",
        "apparent_power",
        "current",
        "frequency",
        "power",
        "reactive_power",
        "speed",
        "volume_flow_rate",
    }
)
# Of a sensor that does not say what it measures: units in which 0 is a value
# like any other.
MEASURED_UNITS = frozenset({"°C", "°F", "K", "%", "°"})


def rank(state: State, value: float) -> int | None:
    """How well the state an entity is in can be said again: the lower the better, None for not.

    ``value`` is what it is stored as. By what the entity IS, never by its name.
    """
    if state.domain in OWN_DOMAINS:
        return 0
    if state.domain in SWITCHED_DOMAINS:
        return 1
    device_class = str(state.attributes.get("device_class") or "")
    if state.domain == "binary_sensor":
        return 1 if device_class in SIGNAL_CLASSES else None
    if state.domain != "sensor":
        return None
    if str(state.attributes.get("state_class") or "") in METER_STATE_CLASSES:
        return None
    unit = str(state.attributes.get("unit_of_measurement") or "")
    if not device_class and not unit:
        return 2 if value in (0.0, 1.0) else None
    if value != 0.0 or device_class not in RESTING_CLASSES or unit in MEASURED_UNITS:
        return None
    return 3


def _apart_by_allowance(limit: int) -> float:
    """How many seconds apart they are at the least, for their share of ``limit`` readings a day."""
    return 86400 / (limit * ALLOWANCE_SHARE)


@dataclass
class Reports:
    """What ``last_reported`` has told of one entity: whether it says the same again, and still does."""

    at: float
    again: int = 0
    longest: float = 0.0

    def note(self, state: State) -> None:
        """Look at the entity once more."""
        at = state.last_reported.timestamp()
        if at > self.at and state.last_updated.timestamp() <= self.at:
            # The same as when it was last looked at, and said since.
            self.again += 1
            self.longest = max(self.longest, at - self.at)
        self.at = at

    def stopped(self, now: float) -> bool:
        """Whether it kept saying the same, and has not for far longer than it ever did."""
        return self.again >= REPORTS_ENOUGH and now - self.at > max(
            REPORTS_SILENT_SECONDS, REPORTS_FACTOR * self.longest
        )


class SignOfLife:
    """Says the state of one entity again while there is nothing else to say.

    One per config entry, beside its forwarder, which does the sending.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        client: TagHistorianClient,
        forwarder: StateForwarder,
        coordinator: QuotaCoordinator,
        selected: list[str],
        min_interval: int,
    ) -> None:
        self.hass = hass
        self.entry = entry
        self._client = client
        self._forwarder = forwarder
        self._coordinator = coordinator
        self._selected = list(selected)
        self._min_interval = min_interval
        self._stats = forwarder.stats
        self._stats.sign_of_life_entity = ""
        self._stats.no_sign_of_life = ""
        # When each was last said again, in this run.
        self._said: dict[str, float] = {}
        # Refused for the tag it would go to: for as long as this runs.
        self._refused: set[str] = set()
        # Whether the account has a production line, the entities whose tag has an
        # alarm of somebody's, and when that was asked.
        self._has_line = False
        self._alarmed: set[str] = set()
        self._asked_at = float("-inf")
        # Before this nothing is tried, and why.
        self._wait_until = float("-inf")
        self._wait_why = ""
        self._reports: dict[str, Reports] = {}
        self._unsub_timer: CALLBACK_TYPE | None = None
        self._busy = False
        self._stopped = False

    @callback
    def async_start(self) -> Callable[[], None]:
        """Begin. Returns what ends it."""
        self._forwarder.on_delivery = self._on_delivery
        self._look_in(SILENCE_SECONDS)

        @callback
        def _stop() -> None:
            self._stopped = True
            self._forwarder.on_delivery = None
            if self._unsub_timer is not None:
                self._unsub_timer()
                self._unsub_timer = None

        return _stop

    # ------------------------------------------------------------------
    # When
    # ------------------------------------------------------------------

    @callback
    def _look_in(self, seconds: float) -> None:
        if self._stopped or self._unsub_timer is not None:
            return
        self._unsub_timer = async_call_later(
            self.hass,
            min(max(seconds, 0.0), SILENCE_SECONDS),
            HassJob(self._on_look, "tag_historian_sign_of_life", cancel_on_shutdown=True),
        )

    @callback
    def _on_look(self, _now: object) -> None:
        self._unsub_timer = None
        self._note_reports()
        left = self._silence_left()
        if left > 0 or self._busy:
            self._look_in(left or SILENCE_SECONDS)
            return
        self._run(self._async_in_silence())

    @callback
    def _on_delivery(self) -> None:
        """Tag Historian has just taken a batch: the house talks. Is one that is kept up due?"""
        self._stats.no_sign_of_life = ""
        if not self._stopped and not self._busy and self._due() is not None:
            self._run(self._async_among_others())

    @callback
    def _run(self, work: Coroutine[Any, Any, None]) -> None:
        self._busy = True
        self.entry.async_create_background_task(
            self.hass, self._async_run(work), "tag_historian_sign_of_life"
        )

    async def _async_run(self, work: Coroutine[Any, Any, None]) -> None:
        try:
            await work
        finally:
            self._busy = False
            self._look_in(self._silence_left() or SILENCE_SECONDS)

    def _interval(self) -> float | None:
        """How long nothing goes out for before one is said again. None: not at all, as far as is known."""
        quota = self._coordinator.data
        if quota is None or quota.measurements_per_day_limit <= 0:
            return None
        limit = quota.measurements_per_day_limit
        if quota.measurements_today >= limit * (1 - ALLOWANCE_LEFT):
            return None
        return max(SILENCE_SECONDS, 2 * self._min_interval, _apart_by_allowance(limit))

    def _silence_left(self) -> float:
        """How much longer nothing may go out for; 0 when it has been long enough."""
        silent = dt_util.utcnow().timestamp() - self._forwarder.delivered_at
        if silent < 0:
            return 0.0  # the clock has been put back
        return max(0.0, (self._interval() or SILENCE_SECONDS) - silent)

    # ------------------------------------------------------------------
    # Whether
    # ------------------------------------------------------------------

    async def _async_in_silence(self) -> None:
        """Nothing has gone out for long enough. Say one again, or note why not."""
        why = self._withheld() or await self._async_ask()
        if not why and not self._has_line:
            why = "the account has no production line"
        # Tag Historian was asked in between, and something may have come meanwhile.
        why = why or self._withheld() or self._lost()
        if not why:
            if self._silence_left() > 0:
                return
            if (chosen := self._choose()) is not None:
                await self._async_say(*chosen)
                return
            why = "none of the selected entities can be said again"
        self._stats.no_sign_of_life = why

    async def _async_among_others(self) -> None:
        """The house talks. What is kept up has its turn between two batches."""
        if self._interval() is None or self._waits():
            return
        if not self._forwarder.wire_free or await self._async_ask():
            return
        due = self._due()
        if due is not None and self._forwarder.wire_free:
            await self._async_say(*due)

    def _withheld(self) -> str:
        """What keeps anything from being said again now, whichever entity. "" for nothing."""
        if self._forwarder.waiting:
            return "readings are waiting to be sent"
        if self._waits():
            return self._wait_why
        if not self._forwarder.wire_free:
            return "the forwarder is not done with what came before"
        if self._interval() is None:
            quota = self._coordinator.data
            if quota is None or quota.measurements_per_day_limit <= 0:
                return "Tag Historian has not said how many readings a day the plan allows"
            return "few of today's readings are left"
        return ""

    def _waits(self) -> bool:
        return dt_util.utcnow().timestamp() < self._wait_until

    def _wait(self, seconds: float, why: str) -> None:
        self._wait_until = dt_util.utcnow().timestamp() + seconds
        self._wait_why = why

    def _note_reports(self) -> None:
        for entity_id in self._selected:
            state = self.hass.states.get(entity_id)
            if state is None or is_missing_state(state.state):
                self._reports.pop(entity_id, None)
            elif (reports := self._reports.get(entity_id)) is not None:
                reports.note(state)
            else:
                self._reports[entity_id] = Reports(state.last_reported.timestamp())

    def _lost(self) -> str:
        """An entity Tag Historian has readings of, and Home Assistant no longer has a state of."""
        now = dt_util.utcnow().timestamp()
        for entity_id in self._selected:
            if not self._forwarder.has_readings_of(entity_id):
                continue
            state = self.hass.states.get(entity_id)
            if state is None:
                return f"{entity_id} is not there"
            if is_missing_state(state.state):
                return f"{entity_id} is {state.state or 'without a state'}"
            if (reports := self._reports.get(entity_id)) is not None and reports.stopped(now):
                return f"{entity_id} has stopped reporting"
        return ""

    async def _async_ask(self) -> str:
        """Know whether there is a line, and which entities have an alarm on their tag. Why not, if not."""
        now = dt_util.utcnow().timestamp()
        if abs(now - self._asked_at) < ASKED_SECONDS:
            return ""
        why = "Tag Historian has not said whether there is a production line"
        alarmed: set[str] = set()
        try:
            has_line = await self._client.async_has_lines()
            if has_line or self._forwarder.said_again:
                why = "Tag Historian has not said which tags have an alarm"
                alarmed = await self._client.async_get_alarm_tags()
            # A tag renamed in Tag Historian takes readings under its former
            # name, and its alarm has the name it has now.
            index = await self._client.async_get_tag_index() if alarmed else {}
        except Exception as err:  # whatever it is, it does not say that there is none
            if isinstance(
                err,
                TagHistorianAnsweredError | TagHistorianAuthError | TagHistorianPermissionError,
            ):
                self._wait(REFUSED_SECONDS, why)
            return why
        self._alarmed = {
            entity_id
            for entity_id in self._selected
            if index.get(name := tag_name_for_entity(self._forwarder.tag_entity(entity_id)), name)
            in alarmed
        }
        self._has_line = has_line
        self._asked_at = now
        return ""

    # ------------------------------------------------------------------
    # Which
    # ------------------------------------------------------------------

    def _fit(self, entity_id: str) -> tuple[int, State, float] | None:
        """How well an entity can be said again now, its state and its value. None if it cannot."""
        if entity_id in self._refused or entity_id in self._alarmed:
            return None
        if (known := self._forwarder.stands(entity_id)) is None:
            return None
        if self._heard_at(entity_id) >= self._stamp().timestamp():
            return None  # it would not be the newest there is of it
        place = rank(*known)
        return None if place is None else (place, *known)

    def _heard_at(self, entity_id: str) -> float:
        never = float("-inf")
        return max(self._forwarder.answered_at(entity_id) or never, self._said.get(entity_id, never))

    def _due(self) -> tuple[State, float] | None:
        """Of those that have been said again before: the one not heard for longest, if that is long."""
        quota = self._coordinator.data
        if quota is None or quota.measurements_per_day_limit <= 0:
            return None
        apart = max(
            KEPT_UP_SECONDS,
            2 * self._min_interval,
            KEPT_UP_MOST * _apart_by_allowance(quota.measurements_per_day_limit),
        )
        now = dt_util.utcnow().timestamp()
        for entity_id in sorted(self._forwarder.said_again, key=self._heard_at):
            if now - self._heard_at(entity_id) < apart:
                return None
            if (fit := self._fit(entity_id)) is not None:
                return fit[1:]
        return None

    def _choose(self) -> tuple[State, float] | None:
        """Which to say again now: one that has to be kept up, else the usual one, else the best."""
        if (due := self._due()) is not None:
            return due
        fit = {
            entity_id: one
            for entity_id in self._selected
            if (one := self._fit(entity_id)) is not None
        }
        for entity_id in self._forwarder.said_again:
            if entity_id in fit:
                return fit[entity_id][1:]
        if not fit:
            return None
        # The one Home Assistant has heard from last, among the best.
        return min(
            fit.values(),
            key=lambda one: (one[0], -one[1].last_reported.timestamp(), one[1].entity_id),
        )[1:]

    # ------------------------------------------------------------------
    # Saying it
    # ------------------------------------------------------------------

    @staticmethod
    def _stamp() -> datetime:
        """The second before this one: a change that comes in this one is newer, whatever happens next."""
        return dt_util.utcnow().replace(microsecond=0) - timedelta(seconds=1)

    async def _async_say(self, state: State, value: float) -> None:
        entity_id = state.entity_id
        stamp = self._stamp()
        try:
            result = await self._forwarder.async_say_again(state, value, stamp)
        except TagHistorianAuthError:
            # The next reading asks for another key, and so does the next look at the quota.
            self._wait(REFUSED_SECONDS, "Tag Historian does not take the API key")
            self._stats.no_sign_of_life = self._wait_why
            return
        except Exception as err:  # it did not get through, and this one is not sent again
            self._stats.no_sign_of_life = str(err) or type(err).__name__
            return
        if result.outcome is not WriteOutcome.OK:
            self._not_taken(entity_id, result)
            return
        self._said[entity_id] = stamp.timestamp()
        self._stats.signs_of_life += 1
        self._stats.sign_of_life_entity = entity_id
        self._stats.no_sign_of_life = ""
        kept = self._forwarder.said_again
        if entity_id not in kept:
            LOGGER.debug("Tag Historian: %s is said again while nothing changes", entity_id)
            self._forwarder.remember_said_again([entity_id, *kept][:KEPT_UP_MOST])

    def _not_taken(self, entity_id: str, result: WriteResult) -> None:
        why = result.message or f"Tag Historian answered: {result.outcome.value}"
        self._stats.no_sign_of_life = why
        if result.outcome in (WriteOutcome.PARTIAL_TAG_QUOTA, WriteOutcome.PARTIAL_REFUSED):
            # Its tag is not there any more, or has become a computed one.
            # Another entity then, the next time.
            self._refused.add(entity_id)
        elif result.outcome in (
            WriteOutcome.DAILY_QUOTA,
            WriteOutcome.BACK_PRESSURE,
            WriteOutcome.UNAVAILABLE,
        ):
            self._wait(result.retry_after, why)
        elif result.outcome is not WriteOutcome.SERVER_ERROR:
            # The clock, the account or the body: the same answer the next time.
            self._wait(REFUSED_SECONDS, why)

