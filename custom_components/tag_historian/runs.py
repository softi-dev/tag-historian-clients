"""The runs Tag Historian found on the account, read back as events.

Two kinds of thing have runs. A LOAD is an appliance Tag Historian recognises
in a power series by the step it makes when it switches on: a water heater, a
car charger, a heat pump's compressor. A MACHINE counted above a power is one
that has a power series of its own: a washing machine on a smart plug, whose
whole programme is one run.

``GET /api/runs/finished`` is the loads and machines there are, and every run
of theirs that finished in the last two days. This module reads it, a fifth
loop beside the push, the quota poll, the import and the unusual hours
(__init__.py), and event.py fires what is new on the event entity of each.

THE API KEEPS NOTHING OF WHAT WAS SAID, so this does. It keeps the runs of
the last answer, and which of them were fired; ``compare`` says what an answer
adds to that. A run not seen before is "finished", once, when it ended within
the last six hours. One that was fired and is now otherwise is "revised"; one
that was fired and is no run any more is "withdrawn" - and that is only said
where the answer says it is complete (``completeTo``), since Tag Historian
goes through its readings in steps. Nothing is worked out of the run itself:
its times and its energy are the API's, and an entry that cannot be read is
left out.

A RUN IS FIRED ONCE. What was compared is saved before anything is fired: a
Home Assistant that stops in between has lost those events rather than fired
them twice after the restart. What a load did before it was first named here is
not news, whenever the answer comes to list it: when each was first named is
kept too, and only a run that ended after that is fired.

NEVER IN THE WAY OF THE READINGS. The first read is a background task, so
setup does not wait for it; the runs are asked for every five minutes at the
soonest, and every half hour while there is no load and no machine; an answer
that has not changed comes without a body (``ETag``); a read that fails makes
the next one later, up to an hour apart; and nothing here touches the
forwarder or its queue.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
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

# Five minutes is the soonest it is worth asking, and the API says the same
# (pollSeconds); an answer that asks for longer is given longer, up to the
# hour. An account with nothing that runs is asked every half hour.
RUNS_POLL_SECONDS = 300
RUNS_IDLE_POLL_SECONDS = 1800
RUNS_SLOWEST_POLL_SECONDS = 3600

# A run that ended longer ago than this when it is first seen is not fired:
# "the washing machine is done" half a day late is not an event. Long enough
# for the hourly pass that stores a load's runs to miss a few hours.
FIRED_WITHIN = timedelta(hours=6)

# What makes a run another than was fired: an edge moved by more than a
# minute, or its energy by more than a hundredth and ten watt-hours.
MOVED_BY = timedelta(minutes=1)
ENERGY_SHARE = 0.01
ENERGY_LEAST_KWH = 0.01

# What waits for an entity that is not there yet after a restart, at most.
RUNS_MOST_WAITING = 20

FINISHED = "run_finished"
REVISED = "run_revised"
WITHDRAWN = "run_withdrawn"
EVENT_TYPES = (FINISHED, REVISED, WITHDRAWN)

LOAD = "load"
MACHINE = "machine"


@dataclass(frozen=True)
class Source:
    """A load or a machine of the account."""

    source_id: str
    kind: str
    name: str
    tag: str
    complete_to: datetime | None = None
    # A machine's id is made from its series' name. These are the ids it had
    # under the names before: renamed, or continued by a new plug's series, it
    # is the same machine, with the same entity and the same runs.
    former: tuple[str, ...] = ()
    # When an answer first named it here. A run that ended before is not news.
    since: datetime | None = None


@dataclass(frozen=True)
class Run:
    """One finished run, and what was said of it here."""

    run_id: str
    source_id: str
    start: datetime
    end: datetime
    energy_kwh: float | None
    end_clear: bool
    # True once an event was fired of it, and gone once that said withdrawn.
    fired: bool = False
    gone: bool = False


@dataclass(frozen=True)
class RunEvent:
    """One event to fire."""

    event_type: str
    run: Run
    replaces: str | None = None

    def attributes(self) -> dict[str, Any]:
        """The event's attributes, as the entity shows them."""
        run = self.run
        attributes: dict[str, Any] = {
            "run_id": run.run_id,
            "start": run.start.isoformat(),
            "end": run.end.isoformat(),
            "duration": round((run.end - run.start).total_seconds()),
            "end_clear": run.end_clear,
        }
        if run.energy_kwh is not None:
            attributes["energy_kwh"] = run.energy_kwh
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
    return value.strip() if isinstance(value, str) and value.strip() else None


def parse_source(raw: Any) -> Source | None:
    """One load or machine of the answer, or None when it cannot be told which it is."""
    if not isinstance(raw, dict):
        return None
    source_id = _text(raw.get("id"))
    name = _text(raw.get("name"))
    tag = _text(raw.get("tagName"))
    kind = raw.get("kind")
    if source_id is None or name is None or tag is None or kind not in (LOAD, MACHINE):
        return None
    former = raw.get("formerIds")
    return Source(
        source_id.lower(),
        kind,
        name,
        tag,
        _time(raw.get("completeTo")),
        tuple(f.lower() for f in map(_text, former if isinstance(former, list) else []) if f),
        _time(raw.get("since")),
    )


def parse_run(raw: Any) -> Run | None:
    """One run of the answer, or None when a part every run has cannot be read."""
    if not isinstance(raw, dict):
        return None
    run_id = _text(raw.get("id"))
    source_id = _text(raw.get("sourceId"))
    start = _time(raw.get("startAt"))
    end = _time(raw.get("endAt"))
    if run_id is None or source_id is None or start is None or end is None or end < start:
        return None
    energy = _number(raw.get("energyKwh"))
    return Run(
        run_id=run_id.lower(),
        source_id=source_id.lower(),
        start=start,
        end=end,
        energy_kwh=energy if energy is not None and energy >= 0 else None,
        end_clear=raw.get("endClear") is not False,
        fired=raw.get("fired") is True,
        gone=raw.get("gone") is True,
    )


def _otherwise(said: Run, now: Run) -> bool:
    """Whether a run is another than was fired, by more than nobody would notice."""
    if abs(said.start - now.start) > MOVED_BY or abs(said.end - now.end) > MOVED_BY:
        return True
    if said.energy_kwh is None or now.energy_kwh is None:
        return False
    off = abs(said.energy_kwh - now.energy_kwh)
    return off > max(ENERGY_LEAST_KWH, ENERGY_SHARE * max(said.energy_kwh, now.energy_kwh))


def renamed(before: Iterable[str], sources: dict[str, Source]) -> dict[str, str]:
    """Which sources of before are named otherwise now: {the id it had: the id it has}."""
    old = set(before)
    moved: dict[str, str] = {}
    for source in sources.values():
        if source.source_id in old:
            continue
        for former in source.former:
            if former in old and former not in sources and former not in moved:
                moved[former] = source.source_id
                break
    return moved


def compare(
    known: Iterable[Run],
    sources: dict[str, Source],
    listed: Iterable[Run],
    complete_from: datetime,
    now: datetime,
) -> tuple[dict[str, Run], list[RunEvent]]:
    """What to keep after an answer, and what to fire for it, oldest end first.

    ``known`` is what the answers before left. A run is news when it ended after
    its source was first named here (``since``), however late it is listed: the
    hourly pass, a sweep under way or a machine that could not be read at first
    brings runs from before that later on. A run missing from this one is
    taken to be the run of the same load that overlaps it in time, when there
    is one: found again at another start, it has another id. That is said only
    when it is another run than was fired. A run that overlaps one that is known
    is never news: it is a part of what was told, found to be two. Nor is it
    when the known one began before ``complete_from``: that run is not whole in
    the answer, and stays what it was fired as. Otherwise a missing run is
    gone only where the answer is complete: it began after ``complete_from``
    and ended before its source's ``complete_to``.
    """
    before = {run.run_id: run for run in known if run.source_id in sources}
    now_listed = {run.run_id: run for run in listed if run.source_id in sources}
    missing = [run for run in before.values() if run.run_id not in now_listed]
    replaced: set[str] = set()
    keep: dict[str, Run] = {}
    events: list[RunEvent] = []

    for run in sorted(now_listed.values(), key=lambda r: (r.end, r.start, r.run_id)):
        was = before.get(run.run_id)
        if was is not None:
            if was.fired and (was.gone or _otherwise(was, run)):
                keep[run.run_id] = replace(run, fired=True)
                events.append(RunEvent(REVISED, run))
            else:
                # As it was fired, so that small changes cannot add up unsaid.
                keep[run.run_id] = was if was.fired else run
            continue

        other = next(
            (
                m
                for m in missing
                if m.source_id == run.source_id
                and m.run_id not in replaced
                and m.start < run.end
                and run.start < m.end
            ),
            None,
        )
        if other is not None:
            replaced.add(other.run_id)
            if other.start < complete_from:
                keep[other.run_id] = other
                continue
            said_so = other.fired and not other.gone and not _otherwise(other, run)
            # As it was fired, as above, under the id it has now.
            keep[run.run_id] = replace(
                run,
                fired=other.fired,
                start=other.start if said_so else run.start,
                end=other.end if said_so else run.end,
                energy_kwh=other.energy_kwh if said_so else run.energy_kwh,
            )
            if other.fired and not said_so:
                events.append(RunEvent(REVISED, run, replaces=other.run_id))
            continue

        part_of = next(
            (
                k
                for k in before.values()
                if k.source_id == run.source_id and k.start < run.end and run.start < k.end
            ),
            None,
        )
        if part_of is not None:
            keep[run.run_id] = replace(run, fired=part_of.fired)
            if part_of.fired:
                events.append(RunEvent(REVISED, run, replaces=part_of.run_id))
            continue

        since = sources[run.source_id].since
        news = since is not None and since < run.end and now - run.end <= FIRED_WITHIN
        keep[run.run_id] = replace(run, fired=news)
        if news:
            events.append(RunEvent(FINISHED, run))

    for run in missing:
        if run.run_id in replaced or run.end <= complete_from:
            continue
        complete_to = sources[run.source_id].complete_to
        if run.gone or complete_to is None or run.end >= complete_to or run.start < complete_from:
            keep[run.run_id] = run
        elif run.fired:
            keep[run.run_id] = replace(run, gone=True)
            events.append(RunEvent(WITHDRAWN, run))

    return keep, events


async def _next_moment() -> None:
    """Let the clock move on: an event entity's state is its time, to the millisecond."""
    await asyncio.sleep(0.002)


class FinishedRuns(DataUpdateCoordinator[dict[str, Source]]):
    """Five-minute poll of ``GET /api/runs/finished``: {id: the load or machine}.

    The data is the sources; the events pass through to whoever subscribed
    for theirs (event.py), once each, when the read has succeeded.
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
            name=f"{DOMAIN} finished runs",
            config_entry=entry,
            update_interval=timedelta(seconds=RUNS_POLL_SECONDS),
            # Every answer is told of, not only one whose sources changed: an
            # answer's events are handed out when it is (async_hand_out).
            always_update=True,
        )
        self._client = client
        self._store = store
        self._failures = 0
        self._etag: str | None = None
        self._asked_for = float(RUNS_POLL_SECONDS)
        self._saved: dict[str, Any] | None = None
        self._known: dict[str, Source] = {}
        self._runs: dict[str, Run] = {}
        self._handlers: dict[str, Callable[[RunEvent], None]] = {}
        self._waiting: dict[str, list[RunEvent]] = {}
        self._taken: list[RunEvent] = []
        # True once the API itself has answered: only then is a load that is
        # not named a load that is gone.
        self.answered = False

    @property
    def sources(self) -> dict[str, Source]:
        """The sources as last answered, or as saved while nothing has answered yet."""
        return self.data if self.data is not None else self._known

    async def async_load(self) -> dict[str, Source]:
        """Read what was kept: the sources, their runs, and which were fired."""
        saved = await self._store.async_load()
        if not isinstance(saved, dict):
            return {}
        for source in map(parse_source, saved.get("sources") or []):
            if source is not None:
                self._known[source.source_id] = source
        for run in map(parse_run, saved.get("runs") or []):
            if run is not None:
                self._runs[run.run_id] = run
        self._saved = self._to_save(self._known, self._runs)
        return dict(self._known)

    @staticmethod
    def _to_save(sources: dict[str, Source], runs: dict[str, Run]) -> dict[str, Any]:
        return {
            "sources": [
                {
                    "id": s.source_id,
                    "kind": s.kind,
                    "name": s.name,
                    "tagName": s.tag,
                    "formerIds": list(s.former),
                    "since": None if s.since is None else s.since.isoformat(),
                }
                for _, s in sorted(sources.items())
            ],
            "runs": [
                {
                    "id": r.run_id,
                    "sourceId": r.source_id,
                    "startAt": r.start.isoformat(),
                    "endAt": r.end.isoformat(),
                    "energyKwh": r.energy_kwh,
                    "endClear": r.end_clear,
                    "fired": r.fired,
                    "gone": r.gone,
                }
                for _, r in sorted(runs.items())
            ],
        }

    @callback
    def async_subscribe(
        self, source_id: str, handler: Callable[[RunEvent], None]
    ) -> CALLBACK_TYPE:
        """Have a source's events handed to ``handler``; what waited for it comes at once."""
        self._handlers[source_id] = handler
        for event in self._waiting.pop(source_id, []):
            handler(event)

        @callback
        def _unsubscribe() -> None:
            if self._handlers.get(source_id) is handler:
                del self._handlers[source_id]

        return _unsubscribe

    async def async_hand_out(self) -> None:
        """Fire what the last answer held.

        Two events of one entity never share a moment. Its state is the time
        it last fired, and a trigger on the state would miss the second.
        """
        events, self._taken = self._taken, []
        fired: set[str] = set()
        for event in events:
            source_id = event.run.source_id
            handler = self._handlers.get(source_id)
            if handler is None:
                waiting = self._waiting.setdefault(source_id, [])
                waiting.append(event)
                del waiting[:-RUNS_MOST_WAITING]
                continue
            if source_id in fired:
                await _next_moment()
            fired.add(source_id)
            handler(event)

    @property
    def has_events(self) -> bool:
        """Whether the last answer held something to fire."""
        return bool(self._taken)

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

    def _worked(self, sources: dict[str, Source]) -> dict[str, Source]:
        self._failures = 0
        least = RUNS_POLL_SECONDS if sources else RUNS_IDLE_POLL_SECONDS
        self.update_interval = timedelta(
            seconds=min(max(self._asked_for, least), RUNS_SLOWEST_POLL_SECONDS)
        )
        return sources

    async def _async_update_data(self) -> dict[str, Source]:
        try:
            answer = await self._client.async_get_finished_runs(self._etag)
        except TagHistorianError as err:
            self._slower()
            raise UpdateFailed(f"Could not read the finished runs: {err}") from err

        if answer is None:
            # A Tag Historian that does not have the endpoint: nothing to
            # fire, and no reason to ask more than once an hour. What is
            # known of the loads stays as it is.
            self._failures = 0
            self._etag = None
            self.update_interval = timedelta(seconds=RUNS_SLOWEST_POLL_SECONDS)
            return self.sources

        if answer.body is None:
            # Nothing has changed since the answer before.
            return self._worked(self.sources)

        complete_from = _time(answer.body.get("from"))
        if complete_from is None:
            self._slower()
            raise UpdateFailed("Could not read the finished runs: the answer does not say from when")

        sources = {
            source.source_id: source
            for source in map(parse_source, answer.body.get("sources") or [])
            if source is not None
        }
        now = dt_util.utcnow()
        listed = [run for run in map(parse_run, answer.body.get("runs") or []) if run is not None]
        moved = renamed(self._known, sources)
        # By the id each has now. One seen for the first time is seen from here on.
        since = {moved.get(key, key): source.since for key, source in self._known.items()}
        sources = {
            key: replace(source, since=since.get(key) or now) for key, source in sources.items()
        }
        runs, events = compare(
            [
                replace(run, source_id=moved.get(run.source_id, run.source_id))
                for run in self._runs.values()
            ],
            sources,
            listed,
            complete_from,
            now,
        )

        # Saved before anything is fired: see "A RUN IS FIRED ONCE" above.
        to_save = self._to_save(sources, runs)
        if to_save != self._saved:
            try:
                await self._store.async_save(to_save)
            except (OSError, HomeAssistantError) as err:
                # Not saved, so not taken: the next answer is compared with
                # what was, and is asked for in full.
                self._slower()
                raise UpdateFailed(f"Could not save the finished runs: {err}") from err
            self._saved = to_save
        for old, new in moved.items():
            if old in self._waiting:
                self._waiting[new] = self._waiting.pop(old)
        self._runs = runs
        self._known = sources
        self._etag = answer.etag
        self.answered = True
        self._taken.extend(events)
        self._asked_for = _number(answer.body.get("pollSeconds")) or RUNS_POLL_SECONDS
        return self._worked(sources)
