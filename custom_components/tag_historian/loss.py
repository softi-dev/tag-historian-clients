"""The mark that a device is gone, for the tags a production line goes by.

A device this Home Assistant has lost contact with has no state: it is
unavailable, or unknown, or its entity is not there at all. That is no reading
and nothing is sent for it, so in Tag Historian its tag keeps the value it had.
Nothing tells that from a value that does not change - least of all this Home
Assistant, which says every minute that what it has not sent is as it was
(sign_of_life.py). A machine whose sensor has lost its power would run for as
long as that lasts.

So one reading more goes for it: the value it was sent last, the time it was
lost, and a status that says that there is no contact with it
(:data:`.api.STATUS_NO_COMMUNICATION`). Tag Historian takes no value from it. The
tag has none from then on, until the next reading of it.

FOR WHICH ONES. Tag Historian says so, in its answer to the sign of life: the
tags the account's production lines go by. For no other, for the mark is a
reading and counts as one. And not for a counter or a meter: what it stands at
is as true while nobody can read it. One that has been taken out of the
selection is lost as well, where a line still goes by its tag: nobody says any
more what its machine does.

WHEN. After LOST_SECONDS without a state, so that one that comes and goes is
left alone. Home Assistant itself comes and goes as well, and nothing it is
connected to is there until it has started: of one that is not back by then
nothing has been known since the run before was last there. The five minutes
count from that, and after an hour's absence they are over when it has started:
then it has SETTLE_SECONDS from the start, for what it comes through may need a
moment, and until they are over it is not said that all is as it was. What was
before the start is this Home Assistant's own absence, and the mark is not for
that: it has the time of the start.

ONCE, and again only when the entity has been back. What has been marked is
saved, so that neither a reload nor a restart marks it a second time.

THE LAST VALUE is the one that was sent last. Of one that was lost before this
could hear of it - it was away when this version came, or when the line was made
- it is not known here, and Tag Historian is asked. Until it has answered, it is
not told that all is as it was.

AND BACK AGAIN. What comes back most often comes back as it was, and a state
that is the same as the one before it is not always sent: the minimum interval
is for that. Here it always is, at once (:meth:`LossWatch.stands_lost`). Nor does
it hang on hearing of it: one that is back while no one listened - in the middle
of a restart, say - is found, and its present state goes.

Where a mark has its place among the readings, and what becomes of one that is
not taken, is the forwarder's (:meth:`StateForwarder.mark_lost`). Whether the tag
of one that does have a state stands at that state is looked after in stands.py.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final

from homeassistant.core import CALLBACK_TYPE, HassJob, HomeAssistant, State, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.start import async_at_started
from homeassistant.util import dt as dt_util

from .api import LastReading
from .const import DOMAIN, LOGGER
from .history import METER_STATE_CLASSES
from .line_protocol import is_missing_state, state_to_value, unit_text
from .stands import Standing

if TYPE_CHECKING:
    from .forwarder import StateForwarder

# How long an entity has no state before it is marked.
LOST_SECONDS = 5 * 60
# How long one that is not there when Home Assistant has started has at the least.
SETTLE_SECONDS = 30
# How often it is looked whether one that is marked is back, unheard.
LOOK_SECONDS = 60

# hass.data key: what is known of this run of Home Assistant (:class:`_Run`). NOT
# in hass.data[DOMAIN], which holds one ForwarderStats per entry id and nothing
# else (async_get_stats).
_RUN: Final = f"{DOMAIN}_run"


@dataclass
class _Run:
    """One run of Home Assistant. An entry may be set up long after its start, or again."""

    # When it had started, in epoch seconds.
    started: float | None = None
    # Until when the run before it was there, by entry id, as far as it wrote that down.
    before: dict[str, float] = field(default_factory=dict)


@dataclass(eq=False)
class Mark:
    """That one entity is lost, on its way to Tag Historian."""

    entity_id: str
    # When it was lost, to the second, and after every reading of it from before.
    at: int
    # The value it was sent last, and the unit that was in.
    value: float
    unit: str | None = None
    # Whether the entity has had a state again since. The next time it has none is
    # another loss, also when nobody can say yet what was sent of it in between.
    over: bool = False
    # How many times it was refused, and before when it is not tried again.
    refusals: int = 0
    not_before: float = float("-inf")


def _reading(saved: Any) -> LastReading | None:
    """One read back from the file, if it is one."""
    if not isinstance(saved, list) or len(saved) != 3:
        return None
    if not all(isinstance(n, int | float) and math.isfinite(n) for n in saved[:2]):
        return None
    return LastReading(saved[0], saved[1], unit_text(saved[2]))


def is_meter(entity_id: str, attributes: Mapping[str, Any]) -> bool:
    """Whether what an entity says is a count, which stands while nobody reads it."""
    return (
        entity_id.startswith("counter.")
        or str(attributes.get("state_class") or "") in METER_STATE_CLASSES
    )


class LossWatch:
    """Knows which of a forwarder's entities have no state, and has it mark them.

    By the entities' ids as they are selected - or were, for those that are not
    any more. The forwarder tells it what it hears of them, what it sends, and
    what Tag Historian has taken.
    """

    def __init__(self, hass: HomeAssistant, forwarder: StateForwarder) -> None:
        self.hass = hass
        self._forwarder = forwarder
        # The tags Tag Historian wants to be told of (:meth:`want`).
        self.tags: frozenset[str] = frozenset()
        # The tags that something is sent to.
        self._served: frozenset[str] = frozenset()
        # The entities that were sent and are not selected any more, and whose
        # tag is none of those: up to when what there is of each can be from here.
        self._left: dict[str, float] = {}
        # Since when each entity that has no state has had none, and since when
        # those have not been listened to. Of all of them: a line may come to go
        # by one that is lost already.
        self._lost: dict[str, float] = {}
        # The newest mark of each entity that Tag Historian has taken no reading
        # of since.
        self._marked: dict[str, Mark] = {}
        # The newest reading there is of each. None: it is not to be marked,
        # because it is a meter, or because Tag Historian has nothing of it or
        # has it as lost already.
        self._last: dict[str, LastReading | None] = {}
        # What the tags stand at, of those that have a state too.
        self.stands = Standing(hass, forwarder, self.is_wanted)
        # Since when those are lost of which nothing can be said yet. They were
        # lost before this could hear of them, and are not in there: then Tag
        # Historian is asked what it has. Or Home Assistant has just started.
        self.unknown: dict[str, float] = {}
        self._asking = False
        self._run = _Run()
        # Until when the run before this one of Home Assistant's was there.
        self._before = float("inf")
        self._started: float | None = None
        self._unsub_started: CALLBACK_TYPE | None = None
        self._unsub_timer: CALLBACK_TYPE | None = None
        self._stopped = False

    def is_wanted(self, entity_id: str) -> bool:
        """Whether a production line goes by the tag of that entity."""
        return bool(self.tags) and self._forwarder.tag_of(entity_id) in self.tags

    # ------------------------------------------------------------------
    # From one run to the next
    # ------------------------------------------------------------------

    def restore(
        self,
        saved: Any,
        renamed: Mapping[str, str],
        sent: Mapping[str, float],
        until: float | None,
    ) -> list[Mark]:
        """Take up what :meth:`saved` gave. The marks that were still to be sent.

        ``renamed`` are the entities that have another id since. ``sent`` are those
        something was sent of, or is about to be, by the ids they have now, and up
        to when that can be. ``until`` is when all this was saved, None where
        nothing was: it is known that this Home Assistant was there then, and not
        that it was there later.

        What is of an entity that is neither selected nor in :attr:`_left` is let
        go of. One that is gone, and whose id something else has now, is not told
        apart from that: they are sent to one tag, and it is the tag that is marked.
        """
        self._run = self.hass.data.setdefault(_RUN, _Run())
        self._before = self._run.before.setdefault(
            self._forwarder.entry.entry_id, float("-inf") if until is None else until
        )
        selected = set(self._forwarder.entity_ids)
        self._served = frozenset(self._forwarder.tag_of(entity_id) for entity_id in selected)
        self._left = {
            entity_id: stamp
            for entity_id, stamp in sent.items()
            if entity_id not in selected
            and self._forwarder.tag_of(entity_id) not in self._served
        }
        known = selected | self._left.keys()

        def rows(key: str) -> list[Any]:
            found = saved.get(key) if isinstance(saved, dict) else None
            return found if isinstance(found, list) else []

        def readings(key: str) -> list[tuple[str, LastReading, list[Any]]]:
            """Those of the entities that it knows, as far as they can be read, and what else is said of each."""
            return [
                (entity_id, reading, row[4:])
                for row in rows(key)
                if isinstance(row, list)
                and row
                and (entity_id := renamed.get(str(row[0]), str(row[0]))) in known
                and (reading := _reading(row[1:4])) is not None
            ]

        def marks(key: str) -> list[Mark]:
            return [
                Mark(entity_id, int(reading.stamp), reading.value, reading.unit, over=over == [True])
                for entity_id, reading, over in readings(key)
            ]

        # Until it is answered anew: it may be a while before it can be asked.
        self.tags = frozenset(map(str, rows("tags")))
        # Of one in _left Tag Historian is asked: somebody else may send it now.
        self._last.update(
            (entity_id, reading) for entity_id, reading, _ in readings("last") if entity_id in selected
        )
        self.stands.restore(saved, renamed, selected)
        self._marked.update((mark.entity_id, mark) for mark in marks("marked"))
        waiting = marks("marks")
        for mark in waiting:
            newest = self._marked.get(mark.entity_id)
            if newest is not None and newest.at == mark.at:
                self._marked[mark.entity_id] = mark  # one and the same
        self._forwarder.stats.told_as_lost = sorted(
            self._marked.keys() - {mark.entity_id for mark in waiting}
        )
        return waiting

    def saved(self, waiting: list[Mark]) -> dict[str, Any]:
        """What the next run needs to know. Next to nothing, where there is no production line."""

        def rows(marks: Iterable[Mark]) -> list[list[Any]]:
            return [[mark.entity_id, mark.at, mark.value, mark.unit, mark.over] for mark in marks]

        return {
            "tags": sorted(self.tags),
            "last": [
                [entity_id, last.stamp, last.value, last.unit]
                for entity_id, last in self._last.items()
                if last is not None and self.is_wanted(entity_id)
            ],
            "marked": rows(self._marked.values()),
            "marks": rows(waiting),
            **self.stands.saved(),
        }

    # ------------------------------------------------------------------
    # What it is told
    # ------------------------------------------------------------------

    @callback
    def async_listen(self) -> None:
        """The forwarder listens from here on: who is lost already?"""
        now = dt_util.utcnow()
        for entity_id in self._forwarder.entity_ids:
            state = self.hass.states.get(entity_id)
            if state is None or is_missing_state(state.state):
                since = now if state is None else state.last_changed
                self._lost[entity_id] = since.timestamp()
            else:
                self._has_a_state(entity_id)
        # One that is chosen again: what it had become meanwhile nobody has said.
        self._take_present_states()
        self._lost.update(dict.fromkeys(self._left, now.timestamp()))
        self._unsub_started = async_at_started(self.hass, self._on_started)

    @callback
    def _on_started(self, _hass: HomeAssistant) -> None:
        if self._run.started is None:
            self._run.started = dt_util.utcnow().timestamp()
        self._started = self._run.started
        self.look()

    def _started_by(self, now: float) -> None:
        """It had started by now. If not, the clock has been put back since: then it is from now on."""
        if self._started is not None:
            self._started = min(self._started, now)

    @callback
    def async_stop(self) -> None:
        self._stopped = True
        if self._unsub_started is not None:
            self._unsub_started()
            self._unsub_started = None
        if self._unsub_timer is not None:
            self._unsub_timer()
            self._unsub_timer = None

    @callback
    def heard(self, entity_id: str, state: State | None, at: datetime) -> None:
        """An entity has another state now, or none."""
        if state is not None and not is_missing_state(state.state):
            since = self._lost.pop(entity_id, None)
            if since is not None and self._started is not None and self._last.get(entity_id):
                # Its time may have been up unseen: a machine that slept.
                self._consider(entity_id, since, at.timestamp())
            self._has_a_state(entity_id)
        elif entity_id not in self._lost:
            self._lost[entity_id] = at.timestamp()
            self._started_by(at.timestamp())
            if self.tags and self._started is not None and self._unsub_timer is None:
                # One that runs is due before this one's time is up. All of
                # them may go at once, with the one thing they come through.
                self._look_in(LOST_SECONDS)

    def _has_a_state(self, entity_id: str) -> None:
        mark = self._marked.get(entity_id)
        if mark is not None and not mark.over:
            mark.over = True
            self._forwarder.save_loss()

    @callback
    def sends(self, entity_id: str, state: State, value: float) -> None:
        """A reading of it is to be sent."""
        if is_meter(entity_id, state.attributes):
            self._last[entity_id] = None
            return
        stamp = state.last_updated.timestamp()
        last = self._last.get(entity_id)
        if last is not None and stamp < last.stamp <= dt_util.utcnow().timestamp():
            return  # read back from the recorder, and older than what is known
        unit = unit_text(state.attributes.get("unit_of_measurement"))
        self._last[entity_id] = LastReading(stamp, value, unit)

    @callback
    def taken(self, entity_id: str, stamp: float, value: float | None = None) -> None:
        """Tag Historian has a reading of it from ``stamp``, of this value where that is known."""
        last = self._last.get(entity_id)
        if value is None and last is not None and math.floor(last.stamp) == math.floor(stamp):
            value = last.value
        self.stands.taken(entity_id, stamp, value)
        if stamp <= dt_util.utcnow().timestamp() + 1:
            self._is_back(entity_id, stamp)

    def _is_back(self, entity_id: str, stamp: float) -> None:
        """Its tag stands at a reading of ``stamp``: is that one from after the mark?

        From the next second on: to the second is what Tag Historian says of its
        newest reading, and that may be the mark itself.
        """
        mark = self._marked.get(entity_id)
        if mark is not None and stamp >= mark.at + 1:
            del self._marked[entity_id]
            self._tell_of(entity_id, lost=False)

    @callback
    def mark_taken(self, mark: Mark) -> None:
        """Tag Historian has a mark."""
        self.stands.lost(mark.entity_id, mark.at)
        if mark.entity_id in self._marked:
            self._tell_of(mark.entity_id, lost=True)

    @callback
    def passed(self, stamp: float) -> None:
        """A mark is not sent any more, and Tag Historian does not have it: a newer reading of its tag goes.

        ``stamp`` is of when that is. Until then it was lost, and nobody has been told.
        """
        self.stands.known_since = max(self.stands.known_since, stamp)

    def _tell_of(self, entity_id: str, *, lost: bool) -> None:
        """For the diagnostic sensor. Another list each time: Home Assistant keeps the one it was given."""
        told = {*self._forwarder.stats.told_as_lost} - {entity_id}
        self._forwarder.stats.told_as_lost = sorted(told | {entity_id} if lost else told)

    @callback
    def want(self, tags: frozenset[str]) -> None:
        """Tag Historian has said which tags it wants to be told of. None, where it has no line."""
        known, self.tags = self.tags, tags
        if tags - known:
            self._take_present_states()
        if tags != known:
            self._forwarder.save_loss()
        self._forget(lambda tag: tag not in tags)
        self.look()

    def _take_present_states(self) -> None:
        """Of one that has sent nothing since this started, the state it is in is the last one.

        Tag Historian has the tag, so something of it has been sent.
        """
        for entity_id in self._forwarder.entity_ids:
            if self._last.get(entity_id) or not self.is_wanted(entity_id):
                continue
            self._last.pop(entity_id, None)
            state = self.hass.states.get(entity_id)
            value = None if state is None else state_to_value(state.state, state.domain)
            if state is not None and value is not None:
                self.sends(entity_id, state, value)
                self.stands.assume(entity_id, state.last_updated.timestamp(), value)

    @callback
    def no_such_tag(self, tag: str) -> bool:
        """Tag Historian has no such tag any more, and makes none: no line goes by it.

        Whether there was a mark for it. It is not wanted again before Tag
        Historian has said so anew: a mark that waited for that would keep this
        Home Assistant from asking.
        """
        self.tags -= {tag}
        return self._forget(lambda other: other == tag)

    def _forget(self, of: Callable[[str], bool]) -> bool:
        """Let go of the marks for these tags that Tag Historian does not have yet, if there are any."""
        forgotten = self._forwarder.forget_marks(
            lambda mark: of(self._forwarder.tag_of(mark.entity_id))
        )
        for mark in forgotten:
            self._marked.pop(mark.entity_id, None)
        return bool(forgotten)

    @callback
    def succeed(self, old: str, new: str, taken: float | None) -> None:
        """``old`` was replaced by ``new``, whose readings go on in its tag (:meth:`StateForwarder.succeed`).

        ``taken`` is the time of the newest reading Tag Historian has taken of
        ``new``, if it was sent before. The tag stands as it did, with the mark
        of the one that is gone: it is for the other now to undo it. A mark that
        Tag Historian does not have yet is let go of. The other may have been
        there all the time, and is marked by itself if it was not.
        """
        self._lost.pop(old, None)
        self.stands.succeed(old, new)
        if (last := self._last.pop(old, None)) is not None:
            self._last.setdefault(new, last)
        mark = self._marked.pop(old, None)
        waited = self._forwarder.forget_marks(lambda mark: mark.entity_id == old)
        if mark is not None and not waited and (taken is None or taken < mark.at):
            self._marked[new] = replace(mark, entity_id=new)

    # ------------------------------------------------------------------
    # Who is to be marked, and who is back
    # ------------------------------------------------------------------

    def stands_lost(self, entity_id: str) -> bool:
        """Whether its tag is a lost one, as far as Tag Historian knows - or will, by what is on its way."""
        mark = self._marked.get(entity_id)
        if mark is None:
            return False
        last = self._last.get(entity_id)
        if last is not None and not mark.at < last.stamp <= dt_util.utcnow().timestamp():
            # From before the mark - or, by a clock that has been put back since,
            # from a time that is still to come: that says nothing of now.
            return True
        # It may have been let go of, by a full buffer. Of a meter that is all there
        # is to go by: what one says is not kept in _last. Nor is it from one run to
        # the next, of one no line goes by any more.
        return not self._forwarder.holds(entity_id, mark.at)

    def _is_said(self, entity_id: str, now: float) -> bool:
        """Whether all there is to say of one without a state is said: it is a meter, or marked.

        One that has been taken away does not say any more that it was a meter. With
        nothing of it to go by, it is not marked either.
        """
        if self._last.get(entity_id, ...) is None and (
            is_meter(entity_id, self._attributes_of(entity_id))
            or (
                self.hass.states.get(entity_id) is None
                and er.async_get(self.hass).async_get(entity_id) is None
            )
        ):
            return True
        stands = self.stands.at(entity_id, now)
        return stands is not None and stands[1] is None

    @callback
    def _on_look(self, _now: object) -> None:
        self._unsub_timer = None
        self.look()

    @callback
    def look(self) -> None:
        """Mark those whose time is up, and look after those that are marked."""
        if self._stopped or self._started is None:
            return
        now = dt_util.utcnow().timestamp()
        self._started_by(now)
        for entity_id in list(self._marked):
            # What a clock that was ahead has stamped may come after a mark.
            stands = self.stands.at(entity_id, now)
            if stands is not None and stands[1] is not None:
                self._is_back(entity_id, stands[0])
        if self.tags and self._forwarder.wire_free:
            self.stands.compare(now, self._lost)
            for entity_id in self.stands.unsaid:
                if entity_id in self._lost and self._is_said(entity_id, now):
                    # It has no state to send, and is not to be marked, or stands
                    # as lost already: there is nothing to say of it until it is
                    # back. All the others are as they were, and that is not
                    # kept back for this one.
                    self.stands.let_be(entity_id)
        waits = [LOOK_SECONDS] if self._marked or self.stands.unsaid else []
        if (coming := self.stands.next_in(now)) is not None:
            waits.append(coming)
        self.unknown = {}
        for entity_id, since in list(self._lost.items()):
            self._lost[entity_id] = min(since, now)
            again_in = self._consider(entity_id, self._lost[entity_id], now)
            if again_in is not None:
                waits.append(again_in)
        if self.unknown.keys() - self._last.keys() and not self._asking:
            self._asking = True
            self._forwarder.entry.async_create_background_task(
                self.hass, self._async_ask(), "tag_historian_loss"
            )
        for entity_id, mark in list(self._marked.items()):
            if entity_id not in self._lost and self.stands_lost(entity_id):
                self.stands.send_present(entity_id, now, after=mark.at)
        self._forwarder.try_marks()
        self._look_in(min(waits, default=None))

    def _consider(self, entity_id: str, since: float, now: float) -> float | None:
        """Mark one that has been lost since then, if its time is up. When to look at it again, if at all."""
        if not self.is_wanted(entity_id):
            return None
        if self.stands_lost(entity_id) and not self._marked[entity_id].over:
            return None
        if entity_id not in self._last and is_meter(entity_id, self._attributes_of(entity_id)):
            self._last[entity_id] = None  # before Tag Historian is asked what it has of it
        if self._last.get(entity_id, ...) is None:
            return None
        started = self._started or 0.0
        begins = max(since, started)
        # Not there when Home Assistant had started: nothing was known of it before either.
        unknown_since = since if since > started else min(begins, self._before)
        if (left := unknown_since + LOST_SECONDS - now) > 0:
            return left
        if (
            entity_id in self._left or entity_id not in self._last
        ) and self._forwarder.holds(entity_id, float("-inf")):
            # The last of it is still to go. Nor is Tag Historian asked before
            # that what it has: it may have it as lost, and be told otherwise by it.
            return LOOK_SECONDS
        if (left := started + SETTLE_SECONDS - now) > 0:
            self.unknown[entity_id] = begins
            return left
        if entity_id in self._last:
            self._mark(entity_id, begins)
        else:
            self.unknown[entity_id] = begins
        return LOOK_SECONDS

    def _look_in(self, seconds: float | None) -> None:
        if self._unsub_timer is not None:
            self._unsub_timer()
            self._unsub_timer = None
        if seconds is not None:
            # A second later, so that those that were lost together are marked
            # together.
            self._unsub_timer = async_call_later(
                self.hass,
                seconds + 1,
                HassJob(self._on_look, "tag_historian_loss", cancel_on_shutdown=True),
            )

    def _attributes_of(self, entity_id: str) -> Mapping[str, Any]:
        """What it says of itself while it has no state - or said, when it is not there at all."""
        if (state := self.hass.states.get(entity_id)) is not None:
            return state.attributes
        known = er.async_get(self.hass).async_get(entity_id)
        return (known and known.capabilities) or {}

    async def _async_ask(self) -> None:
        """Ask Tag Historian what it has last of those nothing is known of here."""
        try:
            last = await self._forwarder.async_last_readings()
        except Exception as err:  # it is asked again at the next look
            LOGGER.debug("Tag Historian did not say what it has last of what is lost: %s", err)
            return
        finally:
            self._asking = False
        for entity_id in self.unknown:
            newest = last.get(self._forwarder.tag_of(entity_id))
            if entity_id in self._left and newest is not None and self._goes_on(entity_id, newest):
                newest = None
            self._last.setdefault(entity_id, newest)
            if newest is not None:
                # By a clock that was ahead it may come after the mark, in the end.
                self.stands.taken(entity_id, newest.stamp, newest.value)
        self.look()

    def _goes_on(self, entity_id: str, newest: LastReading) -> bool:
        """Whether the tag of one that is not selected any more has its readings from another by now.

        One that has taken its place here: the tag has the name of that one now,
        and is still found by the one it had. Or somebody else, for the same
        account: there is a reading that is newer than what was sent from here.
        """
        return newest.tag in self._served or newest.stamp > self._left[entity_id] + 1

    @callback
    def _mark(self, entity_id: str, begins: float) -> None:
        # One held back by the interval is what it was last, and goes before.
        self._forwarder.send_held_back(entity_id)
        if (last := self._last[entity_id]) is None:
            return
        # Readings go to the second. So it is lost from the next whole one on:
        # not before the last reading of it, nor in the same second.
        stands = self.stands.at(entity_id, dt_util.utcnow().timestamp())
        newest = max(math.floor(last.stamp), stands[0] if stands else 0)
        at = max(math.ceil(begins), newest + 1)
        before = self._marked.get(entity_id)
        if before is not None and not before.over:
            # Of the same loss, and from before the last reading: the clock had been
            # put back. This one says it all.
            self._forwarder.forget_marks(lambda waiting: waiting is before)
        mark = self._marked[entity_id] = Mark(entity_id, at, last.value, last.unit)
        self._forwarder.mark_lost(mark)
