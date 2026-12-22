"""What Tag Historian has learned about each tag, read back for Home Assistant.

Tag Historian learns a normal range for a tag from the tag's own history: what
its hours usually are at that hour of the day, on that kind of day, at that
time of year or in that weather. Once a range is learned from twelve months or
more and has held on the tag's own past, Tag Historian judges every finished
hour of the tag against it, about ten minutes past the hour.

``GET /api/alerts/unusual/now`` answers with those judgements, one call for the
whole account, and this module polls it: a fourth loop beside the push, the
quota poll and the import (__init__.py), and the only one that brings anything
other than counts back. binary_sensor.py shows each as an entity.

NOTHING IS WORKED OUT HERE. Whether an hour was unusual, the limits it was
judged by and what chose them all come from the answer. A tag that is not in
it has no proven range, or its latest hour could not be judged, and gets no
state at all: an entry that cannot be read is left out, never repaired.

NEVER IN THE WAY OF THE READINGS. The first read is a background task, so
setup does not wait for it; while no Unusual sensor is enabled it is asked once
an hour, which is only to learn which entities have one; a read that fails
makes the next one later, up to an hour apart; and nothing here touches the
forwarder or its queue.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import dt as dt_util

from .api import TagHistorianClient, TagHistorianError
from .const import DOMAIN, LOGGER

# The answer changes once an hour, some ten minutes past it. Ten minutes is
# the soonest it is worth asking again, and the API says the same
# (pollSeconds); an answer that asks for longer is given longer, up to the
# hour.
UNUSUAL_POLL_SECONDS = 600
UNUSUAL_SLOWEST_POLL_SECONDS = 3600

# The API's words for what chose an hour's limits, as attribute values.
REASONS = {
    "timeOfDay": "time_of_day",
    "dayType": "day_type",
    "dayOfWeek": "day_of_week",
    "season": "season",
    "weather": "weather",
}
SIDES = ("above", "below")


@dataclass(frozen=True)
class UnusualHour:
    """One tag's latest finished hour, as Tag Historian judged it."""

    tag: str
    unusual: bool
    side: str | None
    hour_start: datetime
    hour_end: datetime
    value: float
    low: float
    high: float
    normal_low: float
    normal_high: float
    unit: str | None
    reasons: tuple[str, ...]
    outdoor_temperature: float | None
    held: bool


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


def parse_hour(raw: Any) -> UnusualHour | None:
    """One entry of the answer, or None when any part of it cannot be read.

    All of it or none: a state built from half an answer would be a guess
    about the other half.
    """
    if not isinstance(raw, dict):
        return None
    tag = raw.get("tagName")
    unusual = raw.get("unusual")
    start = _time(raw.get("hourStart"))
    end = _time(raw.get("hourEnd"))
    numbers = [_number(raw.get(key)) for key in ("value", "low", "high", "normalLow", "normalHigh")]
    basis = raw.get("basis")
    if (
        not isinstance(tag, str)
        or not tag
        or not isinstance(unusual, bool)
        or start is None
        or end is None
        or None in numbers
        or not isinstance(basis, list)
        or not basis
        or any(word not in REASONS for word in basis)
    ):
        return None
    side = raw.get("side")
    if unusual != (side in SIDES) or (side is not None and side not in SIDES):
        return None
    unit = raw.get("units")
    value, low, high, normal_low, normal_high = numbers
    return UnusualHour(
        tag=tag,
        unusual=unusual,
        side=side,
        hour_start=start,
        hour_end=end,
        value=value,
        low=low,
        high=high,
        normal_low=normal_low,
        normal_high=normal_high,
        unit=unit if isinstance(unit, str) and unit else None,
        reasons=tuple(REASONS[word] for word in basis),
        outdoor_temperature=_number(raw.get("outdoorC")),
        held=raw.get("held") is True,
    )


def tag_key(tag: str) -> str:
    """Tag names compare without regard to case in Tag Historian."""
    return tag.casefold()


class UnusualCoordinator(DataUpdateCoordinator[dict[str, UnusualHour]]):
    """Ten-minute poll of ``GET /api/alerts/unusual/now``: {tag_key: its latest hour}."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        client: TagHistorianClient,
        shown: Callable[[], bool],
    ) -> None:
        super().__init__(
            hass,
            LOGGER,
            name=f"{DOMAIN} unusual hours",
            config_entry=entry,
            update_interval=timedelta(seconds=UNUSUAL_POLL_SECONDS),
            # Frozen dataclasses in a dict: an hour that has not changed does
            # not write every entity's state again.
            always_update=False,
        )
        self._client = client
        self._shown = shown
        self._failures = 0

    async def _async_update_data(self) -> dict[str, UnusualHour]:
        try:
            answer = await self._client.async_get_unusual_now()
        except TagHistorianError as err:
            # Each failure in a row doubles the wait, up to the hour. A
            # rejected key is the quota poll's to hand to reauthentication;
            # here it is one more read that did not work.
            self._failures += 1
            self.update_interval = timedelta(
                seconds=min(
                    UNUSUAL_POLL_SECONDS * 2 ** min(self._failures, 8),
                    UNUSUAL_SLOWEST_POLL_SECONDS,
                )
            )
            raise UpdateFailed(f"Could not read the unusual hours: {err}") from err

        self._failures = 0
        if not isinstance(answer, dict):
            # A Tag Historian that does not have the endpoint: nothing to
            # show, and no reason to ask more than once an hour.
            self.update_interval = timedelta(seconds=UNUSUAL_SLOWEST_POLL_SECONDS)
            return {}

        asked_for = _number(answer.get("pollSeconds")) or UNUSUAL_POLL_SECONDS
        if not self._shown():
            # Nobody looks: often enough to find an entity that has got a
            # range. Enabling a sensor reloads the entry, which asks at once.
            asked_for = UNUSUAL_SLOWEST_POLL_SECONDS
        self.update_interval = timedelta(
            seconds=min(max(asked_for, UNUSUAL_POLL_SECONDS), UNUSUAL_SLOWEST_POLL_SECONDS)
        )
        hours: dict[str, UnusualHour] = {}
        for raw in answer.get("tags") or []:
            hour = parse_hour(raw)
            if hour is not None:
                hours[tag_key(hour.tag)] = hour
        return hours
