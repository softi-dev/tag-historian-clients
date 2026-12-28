"""One request carries no more than Tag Historian takes in one, and one that did loses nothing.

What Tag Historian takes is 5,000 lines and 5,000 FIELDS, and a reading of ours
has up to five: the value, the friendly name, the unit, the state class and the
last reset. A request above that is answered 413 and nothing of it is stored.
An ordinary house never sends one that large - before its first long outage,
when everything that was held goes out.

Whatever stands in front of a Tag Historian may take less in one request than
it does. That is answered 413 as well.
"""

# ruff: noqa: F811
from __future__ import annotations

from datetime import timedelta

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import async_fire_time_changed

from custom_components.tag_historian.api import (
    TagHistorianConnectionError,
    WriteOutcome,
    WriteResult,
)

from .test_no_loss import Server, drain
from .test_persistence import (  # noqa: F401 - the fixtures are used by name
    POWER,
    entry,
    started,
)

FIELDS = (
    "value=",
    "friendly_name_str=",
    "unit_of_measurement_str=",
    "state_class_str=",
    "last_reset_str=",
)


TOO_LARGE = WriteResult(WriteOutcome.SERVER_ERROR, too_large=True, message="request too large")


class Real:
    """Takes what the real one takes, or less, and answers as our client reads its 413."""

    def __init__(self, takes: int = 5000) -> None:
        self.takes = takes
        self.down = True
        self.values: list[float] = []
        self.too_large = 0
        self.largest = 0

    async def async_get_newest_readings(self) -> dict[str, float | None]:
        return {}

    async def async_write(self, body: str) -> WriteResult:
        if self.down:
            raise TagHistorianConnectionError("down")
        lines = body.splitlines()
        size = max(len(lines), sum(body.count(field) for field in FIELDS))
        self.largest = max(self.largest, size)
        if size > self.takes:
            self.too_large += 1
            return TOO_LARGE
        self.values += [float(line.split(" value=")[1].split(",")[0]) for line in lines]
        return WriteResult(WriteOutcome.OK)


async def an_hour_without_a_network(hass: HomeAssistant, freezer) -> list[float]:
    """A reading a second of a meter that says everything a reading can say of itself."""
    for value in range(3600):
        freezer.tick(timedelta(seconds=1))
        hass.states.async_set(
            POWER,
            str(value),
            {
                "friendly_name": "House",
                "unit_of_measurement": "kWh",
                "state_class": "total",
                "last_reset": dt_util.utcnow().isoformat(),
            },
        )
    await hass.async_block_till_done()
    return [float(value) for value in range(3600)]


async def test_what_an_outage_has_held_is_never_too_large(
    hass: HomeAssistant, started, freezer
) -> None:
    server = Real()
    forwarder = await started(server)
    held = await an_hour_without_a_network(hass, freezer)
    server.down = False
    await drain(hass, freezer, 6)

    assert server.too_large == 0
    assert sorted(server.values) == held
    assert forwarder.stats.dropped_quota == 0
    assert server.largest > 2500, "there was enough in one for this to say something"


@pytest.mark.parametrize("takes", [2500, 300])
async def test_nothing_is_lost_to_something_in_front_that_takes_less(
    hass: HomeAssistant, started, freezer, takes: int
) -> None:
    server = Real(takes)
    forwarder = await started(server)
    held = await an_hour_without_a_network(hass, freezer)
    server.down = False
    for _ in range(40):
        await drain(hass, freezer, 6)
        if len(server.values) >= len(held):
            break

    assert server.too_large, "it was met"
    assert sorted(server.values) == held, "every one of them, and once"
    assert forwarder.stats.dropped_quota == 0


async def test_nor_does_it_hold_what_was_held_up(hass: HomeAssistant, started, freezer) -> None:
    """Half of a full request goes through, and a full one does not: that is met once, and not each time."""
    server = Real(2500)
    await started(server)
    held = await an_hour_without_a_network(hass, freezer)
    server.down = False
    back = dt_util.utcnow()
    for _ in range(300):
        if len(server.values) >= len(held):
            break
        freezer.tick(timedelta(seconds=1))
        async_fire_time_changed(hass, dt_util.utcnow())
        await hass.async_block_till_done()

    assert sorted(server.values) == held
    assert (dt_util.utcnow() - back).total_seconds() < 90


class OneAtATime(Server):
    """Knows the newest it has, to the second. In front of it is something that takes one reading in one."""

    too_large = 0

    async def async_write(self, body: str) -> WriteResult:
        if not self.down and len(body.splitlines()) > 1:
            self.too_large += 1
            return TOO_LARGE
        return await super().async_write(body)


async def test_what_was_too_large_is_not_taken_for_stored(
    hass: HomeAssistant, started, freezer
) -> None:
    """Two of one second, and the first of them is there: that says nothing of the second."""
    server = OneAtATime()
    server.down = True
    forwarder = await started(server)
    freezer.move_to(dt_util.utcnow().replace(microsecond=0))
    for value in range(8):
        freezer.tick(timedelta(seconds=0.4))
        hass.states.async_set(POWER, str(value))
    await hass.async_block_till_done()
    server.down = False
    await drain(hass, freezer, 60)

    assert server.too_large, "it was met"
    server.everything_once(0, 7)
    assert forwarder.stats.dropped_inflight == 0
