"""Whether the tag of each entity a production line goes by stands at the state that entity is in.

Home Assistant says every minute that all is as it was last sent (sign_of_life.py).
But an entity may have a state, all there was to send may have been sent, and its
tag stand at another one:

* a reading stamped by a clock that is ahead is refused, and is not sent again;
* a full buffer lets go of its oldest, for good while the day's allowance is spent;
* now and then there is a reading that cannot be taken at all;
* what a clock stamped that was ahead by some minutes only is taken. Once the
  clock is right that is later than all that is sent - and when its time comes the
  tag stands at that, whatever has been sent meanwhile. So it does at a mark of loss.

A machine that stopped just then would run until it changes the next time, and be
said to every minute.

So it is kept what Tag Historian was last told of each tag, by the time it was told
for, and compared with the state the entity is in. Where they differ that state is
sent, with the time it is, and until the tag has it nobody says that all is as it
was. Only for the tags a line goes by: of any other nothing is said, and nothing is
sent that would not be sent anyway.
"""

from __future__ import annotations

import math
from bisect import insort
from collections.abc import Callable, Container, Mapping
from dataclasses import dataclass
from operator import itemgetter
from typing import TYPE_CHECKING, Any

from homeassistant.core import HomeAssistant, callback
from homeassistant.util import dt as dt_util

from .line_protocol import state_to_value

if TYPE_CHECKING:
    from .forwarder import StateForwarder

# How long the state of one whose tag stands at another is not sent again: twice
# as long each time, up to the longest.
AGAIN_SECONDS = 60
AGAIN_MOST_SECONDS = 15 * 60
# How far back it is kept what a tag was told, and how much of it at the most: a
# clock that is put back is behind some of it. What is stamped further ahead than
# this is refused.
KEPT_SECONDS = 11 * 60
KEPT_MOST = 50
# In the file: a reading of a value that is not known. There is no number for it.
NOT_KNOWN = "?"


@dataclass
class _Unsaid:
    """That the tag of an entity does not stand at the state the entity is in."""

    # Whether that state is sent. Not where its reading was refused for what is in
    # it: it would take along those it is sent with.
    again: bool = True
    # How many times it was sent, and before when it is not sent again.
    tries: int = 0
    not_before: float = float("-inf")


def _is_known(value: float | None) -> bool:
    """Whether what a tag was told is known here. None is: that is the mark that it is lost."""
    return value is None or not math.isnan(value)


class Standing:
    """What Tag Historian has of each entity, by the ids they are selected under."""

    def __init__(
        self, hass: HomeAssistant, forwarder: StateForwarder, wanted: Callable[[str], bool]
    ) -> None:
        """``wanted``: whether a line goes by the tag of an entity."""
        self.hass = hass
        self._forwarder = forwarder
        self._wanted = wanted
        # The last few things each tag was told, by the second they are of: a value,
        # or None for the mark that it is lost, or nan where it is not known here
        # what it was. Missing: nothing is known of it.
        self._told: dict[str, list[tuple[int, float | None]]] = {}
        # Those whose tag stands at something else than they do, and from when on
        # all the others stand right.
        self._unsaid: dict[str, _Unsaid] = {}
        self.known_since = float("-inf")
        self._looked_at = float("-inf")

    # ------------------------------------------------------------------
    # From one run to the next
    # ------------------------------------------------------------------

    def restore(
        self, saved: Any, renamed: Mapping[str, str], selected: Container[str]
    ) -> None:
        """Take up what :meth:`saved` gave, of those that are selected."""

        def rows(key: str, length: int) -> list[tuple[str, list[Any]]]:
            found = saved.get(key) if isinstance(saved, dict) else None
            return [
                (entity_id, row[1:])
                for row in (found if isinstance(found, list) else [])
                if isinstance(row, list)
                and len(row) == length
                and (entity_id := renamed.get(str(row[0]), str(row[0]))) in selected
            ]

        for entity_id, (at, value) in rows("told", 3):
            if value == NOT_KNOWN and isinstance(at, int):
                insort(self._told.setdefault(entity_id, []), (at, math.nan), key=itemgetter(0))
            elif all(n is None or (isinstance(n, int | float) and math.isfinite(n)) for n in (at, value)):
                insort(self._told.setdefault(entity_id, []), (int(at or 0), value), key=itemgetter(0))
        for entity_id, (again,) in rows("unsaid", 2):
            self._unsaid[entity_id] = _Unsaid(again=bool(again))

    def saved(self) -> dict[str, Any]:
        return {
            "told": [
                [entity_id, at, value if _is_known(value) else NOT_KNOWN]
                for entity_id, told in self._told.items()
                if self._wanted(entity_id)
                for at, value in told
            ],
            "unsaid": [[entity_id, self._unsaid[entity_id].again] for entity_id in self.unsaid],
        }

    # ------------------------------------------------------------------
    # What it is told
    # ------------------------------------------------------------------

    @callback
    def taken(self, entity_id: str, stamp: float, value: float | None) -> None:
        """Tag Historian has a reading of it from ``stamp``. None: of what value is not known.

        So it is after Home Assistant was killed. It is asked then for the time of
        the newest reading of each, and that one need not be in what was saved.
        """
        at = math.floor(stamp)
        if value is not None:
            self._tell(entity_id, at, value)
        elif all(second != at for second, _ in self._told.get(entity_id, ())):
            self._tell(entity_id, at, math.nan)

    @callback
    def lost(self, entity_id: str, at: int) -> None:
        """Tag Historian has the mark that it is lost."""
        self._unsaid.pop(entity_id, None)
        self._tell(entity_id, at, None)

    def _tell(self, entity_id: str, at: int, value: float | None) -> None:
        # To the second is what Tag Historian has, and of one second the last.
        told = [one for one in self._told.get(entity_id, ()) if one[0] != at]
        insort(told, (at, value), key=itemgetter(0))
        now = dt_util.utcnow().timestamp()
        since = now - KEPT_SECONDS if self._wanted(entity_id) else now
        while len(told) > 1 and (told[1][0] <= since or len(told) > KEPT_MOST):
            del told[0]
        self._told[entity_id] = told

    @callback
    def not_taken(self, entity_id: str, *, again: bool = True) -> None:
        """Tag Historian does not have a reading of it, and is not sent that one again.

        ``again``: whether it may take the state the entity is in.
        """
        self._unsaid.setdefault(entity_id, _Unsaid()).again = again
        if self._wanted(entity_id):
            self._forwarder.save_loss()

    @callback
    def let_be(self, entity_id: str) -> None:
        """There is no more to say of it as it is now. Nothing said of the others waits for it."""
        self._unsaid.pop(entity_id, None)

    @callback
    def assume(self, entity_id: str, stamp: float, value: float) -> None:
        """A line goes by it from now on, and nothing is known of its tag: it has the state of ``stamp``.

        Tag Historian has the tag, so something of the entity has been sent, and it
        has sent nothing since this started. Not so if that state was refused.
        """
        if (
            self._forwarder.is_left_behind(entity_id)
            or self._forwarder.was_ahead(entity_id, stamp)
            or (entity_id not in self._told and self._forwarder.is_newer(entity_id, stamp))
        ):
            self.not_taken(entity_id)
        elif entity_id not in self._told and entity_id not in self._unsaid:
            self._tell(entity_id, math.floor(stamp), value)

    @callback
    def succeed(self, old: str, new: str) -> None:
        """``new`` has taken the place of ``old``: one tag has what was told of both."""
        self._unsaid.pop(old, None)
        told = [*self._told.pop(old, ()), *self._told.pop(new, ())]
        if told:
            self._told[new] = sorted(told, key=itemgetter(0))

    # ------------------------------------------------------------------
    # What it knows
    # ------------------------------------------------------------------

    def at(self, entity_id: str, now: float) -> tuple[int, float | None] | None:
        """What its tag stands at now, and since which second, as far as that is known here."""
        told = [one for one in self._told.get(entity_id, ()) if one[0] <= now]
        return told[-1] if told else None

    @property
    def unsaid(self) -> list[str]:
        """The entities a line goes by whose tag does not stand at the state they are in."""
        return sorted(entity_id for entity_id in self._unsaid if self._wanted(entity_id))

    def next_in(self, now: float) -> float | None:
        """In how many seconds a tag comes to stand at something a clock that was ahead has stamped."""
        return min(
            (
                next(at for at, _ in told if at > now) - now
                for entity_id, told in self._told.items()
                if told[-1][0] > now and self._wanted(entity_id)
            ),
            default=None,
        )

    @callback
    def compare(self, now: float, lost: Container[str]) -> None:
        """Send the state of those whose tag stands at another one.

        Not of one something is on its way of: that is newer. Nor of one that has no
        state: it is marked when its time is up, and that is what there is to say.
        """
        if now < self._looked_at - 1:
            # The clock has been put back, and may be right now.
            for unsaid in self._unsaid.values():
                unsaid.not_before = now
            self.known_since = min(self.known_since, now)
        self._looked_at = now
        waiting = self._forwarder.those_waiting()
        for entity_id in self._forwarder.entity_ids:
            if entity_id in waiting or entity_id in lost or not self._wanted(entity_id):
                continue
            state = self.hass.states.get(entity_id)
            value = None if state is None else state_to_value(state.state, state.domain)
            if value is None:
                # A word nothing can be made of. There is nothing to send of it.
                self.let_be(entity_id)
                continue
            stands, since = self.at(entity_id, now), state.last_updated.timestamp()
            is_newer = self._forwarder.is_newer(entity_id, since)
            if stands is not None and stands[0] == math.floor(since) and not _is_known(stands[1]):
                # The newest reading Tag Historian has is the one of this very state.
                stands = stands[0], value
                self._tell(entity_id, *stands)
            if entity_id in self._told:
                if stands is not None and stands[1] == value:
                    if self._unsaid.pop(entity_id, None) is not None:
                        self.known_since = max(self.known_since, stands[0])
                    continue
                self._unsaid.setdefault(entity_id, _Unsaid())
            if entity_id in self._unsaid and self._unsaid[entity_id].again:
                # With the time it took that state. But where that was refused, for a
                # clock that is ahead, the tag would stand at the other one until that
                # time has come: then with the time it is. Of one that stands as lost
                # nothing untrue is said meanwhile.
                after = stands[0] if stands is not None else -math.inf if is_newer else now - 1
                if self._forwarder.was_ahead(entity_id, since) and (stands is None or stands[1] is not None):
                    after = now - 1
                self.send_present(entity_id, now, after=after)

    @callback
    def send_present(self, entity_id: str, now: float, *, after: float) -> None:
        """Its tag stands at something else from the second ``after``: send the state it is in.

        Not again before some time has passed, whatever became of it: nothing is
        to be sent over and over.
        """
        unsaid = self._unsaid.get(entity_id, _Unsaid())
        if now < unsaid.not_before:
            return
        if self._forwarder.send_present(entity_id, after=after):
            wait = min(AGAIN_SECONDS * 2 ** min(unsaid.tries, 10), AGAIN_MOST_SECONDS)
            unsaid.tries += 1
            unsaid.not_before = now + wait
            self._unsaid[entity_id] = unsaid
