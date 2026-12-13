"""The runs Tag Historian found of the account's loads, read back as events.

A load is an appliance Tag Historian recognises in a power series by the step
it makes when it switches on: a water heater, a car charger, a heat pump's
compressor. Each time one has run, Tag Historian stores the run - when it
started and ended, and what it used.

``GET /api/loads/runs/feed`` is those runs as a feed: the account's loads, and
what was said of their runs since a cursor. This module reads it, a fifth loop
beside the push, the quota poll, the import and the unusual hours
(__init__.py), and event.py fires each entry on the load's event entity.

NOTHING IS WORKED OUT HERE. Which runs there are, when one is said and what
is said of it all come from the feed. A run is found after the fact: Tag
Historian stores it after the hour it ended in, so "finished" arrives some
minutes to more than an hour after the appliance stopped. Should Tag
Historian later store the run otherwise, the feed says "revised"; should it
no longer be a run, "withdrawn". An entry that cannot be read is left out,
never repaired.

A RUN IS FIRED ONCE. Tag Historian numbers what it says, and the cursor is the
last number taken. It is saved, with the loads, before the events of an answer
are fired: a Home Assistant that stops in between has lost those events rather
than fired them twice after the restart. So has one that is reloaded or
restarted while events wait for a read that failed halfway to be made again. The first read of all has no cursor
and is answered with none of what came before - nothing from before the
integration asked is fired.

NEVER IN THE WAY OF THE READINGS. The first read is a background task, so
setup does not wait for it; the feed is asked every five minutes at the
soonest; a read that fails makes the next one later, up to an hour apart; and
nothing here touches the forwarder or its queue.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.storage import Store
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import dt as dt_util

from .api import TagHistorianClient, TagHistorianError
from .const import DOMAIN, LOGGER

# A run is stored by Tag Historian's hourly pass, so asking sooner brings
# nothing sooner. Five minutes is the soonest it is worth asking, and the API
# says the same (pollSeconds); an answer that asks for longer is given longer,
# up to the hour.
RUNS_POLL_SECONDS = 300
RUNS_SLOWEST_POLL_SECONDS = 3600

# An answer that says there is more is followed by another at once, this many
# times at most: the rest waits for the next poll.
RUNS_MOST_PAGES = 5

# What waits for a load whose entity is not there yet (a load first named in
# the same answer as its run), at most.
RUNS_MOST_WAITING = 20

# The feed's words for what it says of a run, and the event types they are.
EVENT_TYPES = {
    "finished": "run_finished",
    "revised": "run_revised",
    "withdrawn": "run_withdrawn",
}
END_KINDS = ("step", "ramp", "floor", "set")


@dataclass(frozen=True)
class Load:
    """One load of the account, as the feed names it."""

    load_id: str
    name: str
    tag: str | None = None
    unit: str | None = None


@dataclass(frozen=True)
class RunEvent:
    """One thing Tag Historian said of a run."""

    event_type: str
    load_id: str
    run_id: str
    start: datetime
    end: datetime
    duration: float
    energy_kwh: float | None
    end_kind: str | None
    end_clear: bool | None
    replaces: str | None

    def attributes(self) -> dict[str, Any]:
        """The event's attributes, as the entity shows them."""
        attributes: dict[str, Any] = {
            "run_id": self.run_id,
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "duration": self.duration,
        }
        if self.energy_kwh is not None:
            attributes["energy_kwh"] = self.energy_kwh
        if self.end_kind is not None:
            attributes["end_kind"] = self.end_kind
        if self.end_clear is not None:
            attributes["end_clear"] = self.end_clear
        if self.replaces is not None:
            attributes["replaces"] = self.replaces
        return attributes


def _number(value: Any) -> float | None:
    # bool is an int in Python, and True is not a measurement.
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    number = float(value)
    return number if number == number and abs(number) != float("inf") else None


def _time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    parsed = dt_util.parse_datetime(value)
    if parsed is None:
        return None
    # The API answers in UTC; a stamp without a zone is one of those.
    return parsed.replace(tzinfo=dt_util.UTC) if parsed.tzinfo is None else dt_util.as_utc(parsed)


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def parse_load(raw: Any) -> Load | None:
    """One load of the answer, or None when it has no id or no name."""
    if not isinstance(raw, dict):
        return None
    load_id = _text(raw.get("loadId"))
    name = _text(raw.get("name"))
    if load_id is None or name is None or not name.strip():
        return None
    return Load(load_id.lower(), name.strip(), _text(raw.get("tagName")), _text(raw.get("units")))


def parse_event(raw: Any) -> RunEvent | None:
    """One entry of the answer, or None when a part every event has cannot be read.

    Which run, of which load, what is said of it, and when it started and
    ended: all of those or nothing. The energy is left out when the load's
    series is not in W, kW or MW, and so is how the end was found when the
    answer has a word for it this version does not know.
    """
    if not isinstance(raw, dict):
        return None
    event_type = EVENT_TYPES.get(raw.get("kind"))
    load_id = _text(raw.get("loadId"))
    run_id = _text(raw.get("runId"))
    start = _time(raw.get("startAt"))
    end = _time(raw.get("endAt"))
    if event_type is None or load_id is None or run_id is None or start is None or end is None:
        return None
    if end < start:
        return None
    duration = _number(raw.get("durationSeconds"))
    energy = _number(raw.get("energyKwh"))
    end_kind = raw.get("end")
    end_clear = raw.get("endClear")
    replaces = _text(raw.get("replaces"))
    return RunEvent(
        event_type=event_type,
        load_id=load_id.lower(),
        run_id=run_id.lower(),
        start=start,
        end=end,
        duration=duration if duration is not None and duration >= 0 else (end - start).total_seconds(),
        energy_kwh=energy if energy is not None and energy >= 0 else None,
        end_kind=end_kind if end_kind in END_KINDS else None,
        end_clear=end_clear if isinstance(end_clear, bool) else None,
        replaces=replaces.lower() if replaces else None,
    )


class RunFeed(DataUpdateCoordinator[dict[str, Load]]):
    """Five-minute poll of ``GET /api/loads/runs/feed``: {load id: the load}.

    The data is the loads; the events pass through to whoever subscribed for
    their load (event.py), once each, when the read has succeeded.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        client: TagHistorianClient,
        store: Store[dict[str, Any]],
    ) -> None:
        super().__init__(
            hass,
            LOGGER,
            name=f"{DOMAIN} load runs",
            config_entry=entry,
            update_interval=timedelta(seconds=RUNS_POLL_SECONDS),
            # Every answer is told of, not only one whose loads changed: an
            # answer's events are handed out when it is (async_hand_out).
            always_update=True,
        )
        self._client = client
        self._store = store
        self._failures = 0
        self._cursor: str | None = None
        self._saved: dict[str, Any] | None = None
        self._known: dict[str, Load] = {}
        self._handlers: dict[str, Callable[[RunEvent], None]] = {}
        self._waiting: dict[str, list[RunEvent]] = {}
        self._taken: list[RunEvent] = []
        # True once the feed itself has answered: only then is a load that is
        # not named a load that is gone.
        self.answered = False

    @property
    def loads(self) -> dict[str, Load]:
        """The loads as last answered, or as saved while nothing has answered yet."""
        return self.data if self.data is not None else self._known

    async def async_load(self) -> dict[str, Load]:
        """Read where the feed was read to, and the loads it named then."""
        saved = await self._store.async_load()
        if not isinstance(saved, dict):
            return {}
        cursor = saved.get("cursor")
        self._cursor = cursor if isinstance(cursor, str) and cursor else None
        loads = saved.get("loads")
        if isinstance(loads, list):
            for raw in loads:
                load = parse_load(raw)
                if load is not None:
                    self._known[load.load_id] = load
        self._saved = self._to_save(self._cursor, self._known)
        return dict(self._known)

    @staticmethod
    def _to_save(cursor: str | None, loads: dict[str, Load]) -> dict[str, Any]:
        return {
            "cursor": cursor,
            "loads": [
                {"loadId": load.load_id, "name": load.name, "tagName": load.tag, "units": load.unit}
                for load in sorted(loads.values(), key=lambda load: load.load_id)
            ],
        }

    @callback
    def async_subscribe(
        self, load_id: str, handler: Callable[[RunEvent], None]
    ) -> CALLBACK_TYPE:
        """Have a load's events handed to ``handler``; what waited for it comes at once."""
        self._handlers[load_id] = handler
        for event in self._waiting.pop(load_id, []):
            handler(event)

        @callback
        def _unsubscribe() -> None:
            if self._handlers.get(load_id) is handler:
                del self._handlers[load_id]

        return _unsubscribe

    @callback
    def async_hand_out(self) -> None:
        """Fire what the last answers held, once the read they came in has succeeded.

        A listener of this coordinator's own (event.py adds it first), not a
        step of the read: while a read is under way after one that failed,
        the entities are still unavailable, and an event fired then would be
        a state nobody sees change. Events taken before a read failed halfway
        wait here for the next one that works.
        """
        if not self.last_update_success or not self.answered:
            return
        events, self._taken = self._taken, []
        loads = self.loads
        for event in events:
            if event.load_id not in loads:
                # Said of a load that is gone: there is no entity to fire it on.
                continue
            handler = self._handlers.get(event.load_id)
            if handler is not None:
                handler(event)
                continue
            waiting = self._waiting.setdefault(event.load_id, [])
            waiting.append(event)
            del waiting[:-RUNS_MOST_WAITING]
        for load_id in [load_id for load_id in self._waiting if load_id not in loads]:
            del self._waiting[load_id]

    def _slower(self) -> None:
        # Each failure in a row doubles the wait, up to the hour. A rejected
        # key is the quota poll's to hand to reauthentication; here it is one
        # more read that did not work.
        self._failures += 1
        self.update_interval = timedelta(
            seconds=min(
                RUNS_POLL_SECONDS * 2 ** min(self._failures, 8),
                RUNS_SLOWEST_POLL_SECONDS,
            )
        )

    async def _async_update_data(self) -> dict[str, Load]:
        loads = self.loads
        asked_for: float | None = None
        for _ in range(RUNS_MOST_PAGES):
            try:
                answer = await self._client.async_get_run_feed(self._cursor)
            except TagHistorianError as err:
                self._slower()
                raise UpdateFailed(f"Could not read the loads' runs: {err}") from err

            if not isinstance(answer, dict):
                # A Tag Historian that does not have the endpoint: nothing to
                # fire, and no reason to ask more than once an hour. What is
                # known of the loads stays as it is.
                self._failures = 0
                self.update_interval = timedelta(seconds=RUNS_SLOWEST_POLL_SECONDS)
                return loads

            cursor = answer.get("cursor")
            if not isinstance(cursor, str) or not cursor:
                self._slower()
                raise UpdateFailed("Could not read the loads' runs: the answer has no cursor")

            loads = {}
            for raw in answer.get("loads") or []:
                load = parse_load(raw)
                if load is not None:
                    loads[load.load_id] = load
            events = [
                event
                for event in (parse_event(raw) for raw in answer.get("events") or [])
                if event is not None
            ]

            # Saved before anything is fired: see "A RUN IS FIRED ONCE" above.
            to_save = self._to_save(cursor, loads)
            if to_save != self._saved:
                try:
                    await self._store.async_save(to_save)
                except (OSError, HomeAssistantError) as err:
                    # Not saved, so not taken: the same cursor is asked again.
                    self._slower()
                    raise UpdateFailed(
                        f"Could not save where the loads' runs were read to: {err}"
                    ) from err
                self._saved = to_save
            self._cursor = cursor
            self._known = loads
            self.answered = True
            self._taken.extend(events)

            asked_for = _number(answer.get("pollSeconds"))
            if answer.get("more") is not True:
                break

        self._failures = 0
        self.update_interval = timedelta(
            seconds=min(
                max(asked_for or RUNS_POLL_SECONDS, RUNS_POLL_SECONDS),
                RUNS_SLOWEST_POLL_SECONDS,
            )
        )
        return loads
