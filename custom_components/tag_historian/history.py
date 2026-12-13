"""Read what Home Assistant's recorder kept, for the import and the backfill.

One module, so that both callers read the recorder the same way, and one
function that queries it (:func:`async_recorded_states`) for a test to stand
in for. Two choices in it are load-bearing:

* ``state_changes_during_period`` returns the rows where the STATE changed -
  not the ones where only an attribute did - which is what a reading is. A
  battery level attribute ticking over is not a new reading of the sensor.

* ``include_start_time_state=False``. With it on, the recorder adds a state
  stamped at the start of the window carrying whatever value was in force
  then. That is a real value at an invented time, and stored as a reading it
  would say the sensor reported at a moment it did not. History is imported as
  it was recorded or not at all.

Long-term statistics (the hourly mean/min/max Home Assistant keeps after the
recorder purges its states) are not read here: they are not readings, and
nothing sends them as readings. statistics.py reads them, for the history
import's first phase, and they go to Tag Historian as what they are - hourly
summaries, kept in its hour tier and marked as Home Assistant's statistics.

And one entity is not always one id. Renaming an entity moves its recorded
history to the new id - unless the new id has a recorded history of its own,
and then Home Assistant leaves both where they are (it logs "Cannot migrate
history ... because the new entity_id is already in use"). That is the
replaced meter whose successor was given the old meter's id, the case
renames.py merges: under the new id the recorder then holds the OLD meter's
readings, and the new one's are under the id it had before.
:func:`async_source` says where an entity's history is, for both callers.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta

from homeassistant.core import HomeAssistant, State
from homeassistant.helpers import entity_registry as er

RECORDER_DOMAIN = "recorder"

# The state classes of a meter: a reading that only grows, or one that grows
# and starts over (Home Assistant's SensorStateClass). A meter's held reading
# goes out even when its value is the one sent last: its last reset may not be.
METER_STATE_CLASSES = frozenset({"total", "total_increasing"})


@dataclass(frozen=True)
class Source:
    """Where one entity's recorded history is.

    Under ``entity_id``; or, for an entity renamed onto an id that had a
    recorded history of its own, under ``former_id`` up to ``until`` - the
    last row recorded there, which is the moment the entity left that id:
    the recorder writes an empty state for it then - and under ``entity_id``
    only after it.
    """

    entity_id: str
    former_id: str | None = None
    until: datetime | None = None


def recorder_ready(hass: HomeAssistant) -> bool:
    """Whether the recorder is set up and can be asked anything."""
    return RECORDER_DOMAIN in hass.config.components


def recorder_keep_days(hass: HomeAssistant) -> int | None:
    """How many days of states the recorder keeps (purge_keep_days), if known.

    None too for a recorder set never to purge by itself (``auto_purge:
    false``): it has a number of days all the same, ten unless set otherwise,
    and keeps everything.
    """
    if not recorder_ready(hass):
        return None
    from homeassistant.components.recorder import get_instance

    try:
        instance = get_instance(hass)
        if getattr(instance, "auto_purge", True) is False:
            return None
        return int(instance.keep_days)
    except (KeyError, AttributeError, TypeError, ValueError):
        return None


async def async_source(hass: HomeAssistant, entity_id: str, former_id: str | None) -> Source:
    """Where the history of ``entity_id`` is, given the id it had before a rename, if any.

    ``former_id`` is the id whose tag the entity's readings still go to
    (renames.py ``send_as``), known for as long as the rename waits to be
    settled. When no state is recorded under it any more, Home Assistant
    moved the history to the new id, and it is read there as usual - as it is
    when something else has the old id now, whose states those would be.
    """
    if former_id is None or former_id == entity_id or _in_use(hass, former_id):
        return Source(entity_id)
    until = await async_last_recorded(hass, former_id)
    if until is None:
        return Source(entity_id)
    return Source(entity_id, former_id, until)


def _in_use(hass: HomeAssistant, entity_id: str) -> bool:
    """Whether some entity has this id now - in the registry, or with a state of its own."""
    return (
        er.async_get(hass).async_get(entity_id) is not None
        or hass.states.get(entity_id) is not None
    )


def says_nothing_new(state: State, value: float, last_value: float | None) -> bool:
    """Whether a reading held back is only what was sent last, over again.

    Only an attribute changed, or it went and came back within the interval:
    Tag Historian is on that value already.
    """
    if str(state.attributes.get("state_class") or "") in METER_STATE_CLASSES:
        return False
    return value == last_value


class Pace:
    """The minimum interval over one entity's recorded readings, as the live path keeps it.

    Given them in time order, :meth:`take` says which go out. A reading too
    soon after the last one waits, the newest one only, and goes out when the
    interval is up (``StateForwarder._hold_trailing``): so a burst ends on the
    reading the entity ended on. What waits when there are no more is in
    ``waiting``, for the caller to send or hand on.
    """

    def __init__(
        self, interval: float, last: float | None, last_value: float | None = None
    ) -> None:
        self.interval = interval
        # What the interval runs from, and the value last sent.
        self.last = last
        self.last_value = last_value
        self.waiting: tuple[State, float] | None = None

    def take(self, state: State, value: float) -> list[tuple[State, float, float]]:
        """What goes out now this one is known: (state, value, what the interval runs from then)."""
        stamp = state.last_updated.timestamp()
        out: list[tuple[State, float, float]] = []
        if self.last is not None:
            if self.waiting is not None and self._since(self.last, stamp) > self.interval:
                # Its interval was up before this one was made.
                held, held_value = self.waiting
                self.last += self.interval
                self.last_value, self.waiting = held_value, None
                out.append((held, held_value, self.last))
            if self._since(self.last, stamp) < self.interval:
                self.waiting = (
                    None if says_nothing_new(state, value, self.last_value) else (state, value)
                )
                return out
        self.last, self.last_value, self.waiting = stamp, value, None
        out.append((state, value, stamp))
        return out

    @staticmethod
    def _since(last: float, stamp: float) -> float:
        # To the microsecond, which is what the live path compares in.
        return round(stamp - last, 6)


async def async_states(
    hass: HomeAssistant, source: Source, start: datetime, end: datetime
) -> list[State]:
    """Every recorded state change of one entity strictly inside (start, end), oldest first.

    For an entity renamed onto an id with a history of its own, the states up
    to the rename come from its former id, and nothing the new id recorded
    before then is read: that is the other entity's.
    """
    if source.former_id is None or source.until is None:
        return await async_recorded_states(hass, source.entity_id, start, end)
    # The microsecond keeps the former id's last state inside the first read;
    # the second starts after it.
    before = await async_recorded_states(
        hass, source.former_id, start, min(end, source.until + timedelta(microseconds=1))
    )
    after = await async_recorded_states(hass, source.entity_id, max(start, source.until), end)
    return before + after


async def async_recorded_states(
    hass: HomeAssistant, entity_id: str, start: datetime, end: datetime
) -> list[State]:
    """Every recorded state change of one entity id strictly inside (start, end), oldest first."""
    if not recorder_ready(hass) or end <= start:
        return []

    from homeassistant.components.recorder import get_instance, history

    changes = await get_instance(hass).async_add_executor_job(
        lambda: history.state_changes_during_period(
            hass,
            start,
            end,
            entity_id=entity_id,
            no_attributes=False,
            descending=False,
            include_start_time_state=False,
        )
    )
    return [
        state
        for state in changes.get(entity_id, [])
        if start < state.last_updated < end
    ]


async def async_written(hass: HomeAssistant, within: float) -> bool:
    """Wait until what the recorder has been handed is written, ``within`` seconds at most.

    It commits every few seconds, and nothing at all until Home Assistant has
    started: a state set just before is not in an answer read before that.
    """
    if not recorder_ready(hass):
        return True
    from homeassistant.components.recorder import get_instance

    try:
        async with asyncio.timeout(within):
            await get_instance(hass).async_block_till_done()
    except KeyError:  # no recorder to wait for
        return True
    except TimeoutError:
        return False
    return True


async def async_last_recorded(hass: HomeAssistant, entity_id: str) -> datetime | None:
    """When the newest state recorded under this id was, if any is."""
    if not recorder_ready(hass):
        return None

    from homeassistant.components.recorder import get_instance, history

    changes = await get_instance(hass).async_add_executor_job(
        history.get_last_state_changes, hass, 1, entity_id
    )
    states = changes.get(entity_id.lower()) or []
    return states[-1].last_updated if states else None
