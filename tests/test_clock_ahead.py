"""Readings Tag Historian refuses because this Home Assistant's clock is ahead.

Since API 1.0.116 a reading stamped more than ten minutes ahead of the server's
clock is not stored: a batch of nothing else is a 400, and one with others in
it a 422 with the others written. The 422 is also the tag limit's answer, and
was read as nothing but that. The stand-in here answers in the API's own words
(InfluxWriteController.Write), by a clock of its own.
"""

# ruff: noqa: F811
from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.util import dt as dt_util

from custom_components.tag_historian.api import (
    TagHistorianClient,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import DOMAIN, ISSUE_TAG_QUOTA
from custom_components.tag_historian.forwarder import (
    MAX_AHEAD_SPANS,
    ForwarderStats,
)
from custom_components.tag_historian.repairs import issue_id
from custom_components.tag_historian.sensor import DELIVERY_SENSORS

from .test_no_loss import Server, drain, later, missed, put
from .test_persistence import (  # noqa: F401 - the fixtures are used by name
    DOOR,
    POWER,
    T0,
    entry,
    recorder,
    started,
)

WRITE_URL = "https://api.taghistorian.com/api/v2/write?precision=s"
AHEAD = (
    "points dropped: stamped more than 10 minutes ahead of the server's clock "
    "(2026-10-17T08:00:00Z; the first is 2026-10-17T09:00:20Z, 60 minutes ahead; "
    "tags: sensor.house_power) - check the sender's clock and time zone"
)
QUOTA = "points dropped: tag quota exceeded (new tags: sensor.a, sensor.b)"
COMPUTED = "points dropped: the names are computed tags', which take no readings (sensor.sum)"
WRITTEN = "points for existing tags were written"


async def _write(hass, aioclient_mock, status: int, message: str) -> WriteResult:
    aioclient_mock.post(WRITE_URL, status=status, json={"code": "x", "message": message})
    client = TagHistorianClient(async_get_clientsession(hass), "api.taghistorian.com", "no-key")
    return await client.async_write("W value=1 1")


@pytest.mark.parametrize(
    ("status", "message", "outcome", "quota", "ahead", "other", "names"),
    [
        (400, f"3 {AHEAD}; no reading was stored", WriteOutcome.ALL_AHEAD, None, 3, 0, []),
        (422, f"2 {AHEAD}; the other points were written", WriteOutcome.PARTIAL_REFUSED, 0, 2, 0, []),
        (422, f"4 {QUOTA}; {WRITTEN}", WriteOutcome.PARTIAL_TAG_QUOTA, 4, 0, 0, ["sensor.a", "sensor.b"]),
        (
            422,
            f"4 {QUOTA}; 2 {AHEAD}; {WRITTEN}",
            WriteOutcome.PARTIAL_TAG_QUOTA,
            4,
            2,
            0,
            ["sensor.a", "sensor.b"],
        ),
        (422, f"5 {COMPUTED}; {WRITTEN}", WriteOutcome.PARTIAL_REFUSED, 0, 0, 5, []),
        (
            422,
            f"5 {COMPUTED}; 4 {QUOTA}; 2 {AHEAD}; {WRITTEN}",
            WriteOutcome.PARTIAL_TAG_QUOTA,
            4,
            2,
            5,
            ["sensor.a", "sensor.b"],
        ),
    ],
)
async def test_the_body_says_what_was_refused(
    hass: HomeAssistant, aioclient_mock, caplog, status, message, outcome, quota, ahead, other, names
) -> None:
    result = await _write(hass, aioclient_mock, status, message)

    assert result.outcome is outcome
    assert result.dropped_points == quota
    assert result.refused_ahead == ahead
    assert result.refused_other == other
    assert result.skipped_tags == names
    assert not result.retryable
    if ahead:
        assert result.ahead_after == int((T0 + timedelta(minutes=10)).timestamp())
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


async def test_another_400_is_still_a_body_built_wrong(hass: HomeAssistant, aioclient_mock) -> None:
    result = await _write(hass, aioclient_mock, 400, "unable to parse 'x': missing fields")
    assert result.outcome is WriteOutcome.REJECTED


class ClockServer(Server):
    """Refuses what is stamped more than ten minutes ahead of a clock of its own."""

    def __init__(self) -> None:
        super().__init__()
        # How far Home Assistant's clock is ahead of the right one.
        self.ahead = timedelta(0)
        self.refused: list[str] = []
        self.names_its_clock = True

    async def async_write(self, body: str) -> WriteResult:
        lines = body.splitlines()
        now = dt_util.utcnow() - self.ahead
        limit = now.timestamp() + 600
        late = [line for line in lines if int(line.rsplit(" ", 1)[1]) > limit]
        if self.down or not late:
            return await super().async_write(body)
        self.requests += 1
        self.refused.extend(late)
        self.stored.extend(line for line in lines if line not in late)
        clock = now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        message = f"{len(late)} {AHEAD}".replace("2026-10-17T08:00:00Z", clock)
        return WriteResult(
            WriteOutcome.ALL_AHEAD if len(late) == len(lines) else WriteOutcome.PARTIAL_REFUSED,
            refused_ahead=len(late),
            ahead_after=int(now.timestamp()) + 600 if self.names_its_clock else None,
            message=message,
        )

    def put_ahead(self, freezer, by: timedelta) -> None:
        """Home Assistant's clock jumps; the server's goes on as it was."""
        freezer.move_to(dt_util.utcnow() + by)
        self.ahead += by

    def put_right(self, freezer) -> None:
        freezer.move_to(dt_util.utcnow() - self.ahead)
        self.ahead = timedelta(0)


@pytest.fixture(autouse=True)
def at_t0(freezer) -> None:
    freezer.move_to(T0)


def _card(hass, entry):
    return ir.async_get(hass).async_get_issue(DOMAIN, issue_id(entry, ISSUE_TAG_QUOTA))


def _dropped(stats: ForwarderStats) -> int:
    return next(d for d in DELIVERY_SENSORS if d.key == "readings_dropped").value_fn(stats)


@pytest.mark.parametrize("names_its_clock", [True, False])
async def test_a_batch_from_both_sides_of_the_step(
    hass: HomeAssistant, entry, started, recorder, freezer, caplog, names_its_clock
) -> None:
    """The rest is stored, the refused are counted as what they are, no card, nothing again."""
    server = ClockServer()
    server.names_its_clock = names_its_clock
    forwarder = await started(server, [POWER, DOOR])
    await put(hass, recorder, freezer, POWER, 1)
    await put(hass, recorder, freezer, DOOR, "on")
    server.put_ahead(freezer, timedelta(hours=1))
    await put(hass, recorder, freezer, POWER, 2)
    await put(hass, recorder, freezer, POWER, 3)
    await later(hass)
    await drain(hass, freezer, 3)

    assert server.values() == [1.0]
    assert server.values("back_door") == [1.0]
    assert len(server.refused) == 2, "never sent again"
    assert forwarder.stats.dropped_ahead == 2
    assert forwarder.stats.dropped_quota == 0
    assert forwarder.stats.sent == 2
    assert _dropped(forwarder.stats) == 2
    assert "ahead of the server's clock" in forwarder.stats.last_error
    assert _card(hass, entry) is None
    assert "Home Assistant's clock is ahead" in caplog.text
    # The watermark is at what was stored, not in the future.
    assert forwarder._acked[POWER] == (T0 + timedelta(seconds=20)).timestamp()


async def test_a_tag_limit_and_a_clock_in_one_answer(
    hass: HomeAssistant, entry, started, freezer
) -> None:
    class Both:
        async def async_write(self, body: str) -> WriteResult:
            return WriteResult(
                WriteOutcome.PARTIAL_TAG_QUOTA,
                skipped_tags=["binary_sensor.back_door"],
                dropped_points=1,
                refused_ahead=1,
                message=f"1 {QUOTA}; 1 {AHEAD}; {WRITTEN}",
            )

    forwarder = await started(Both(), [POWER, DOOR])
    hass.states.async_set(POWER, "1")
    hass.states.async_set(DOOR, "on")
    freezer.tick(timedelta(hours=1))
    hass.states.async_set(POWER, "2")
    await hass.async_block_till_done()
    await later(hass)

    assert forwarder.stats.dropped_quota == 1
    assert forwarder.stats.dropped_ahead == 1
    assert forwarder.stats.sent == 1
    card = _card(hass, entry)
    assert card is not None
    assert card.translation_placeholders["dropped_points"] == "1"


async def test_a_clock_wrong_for_long_is_in_the_log_once_an_hour(
    hass: HomeAssistant, started, recorder, freezer, caplog
) -> None:
    server = ClockServer()
    server.put_ahead(freezer, timedelta(hours=2))
    forwarder = await started(server)
    for value in range(1, 11):
        await put(hass, recorder, freezer, POWER, value)
        await later(hass)

    assert forwarder.stats.dropped_ahead == 10
    assert len(server.refused) == 10
    assert caplog.text.count("Home Assistant's clock is ahead") == 1


async def test_put_right_the_readings_go_on_at_once(
    hass: HomeAssistant, started, recorder, freezer
) -> None:
    """The interval ran from a stamp an hour ahead, and held everything back until it had come."""
    server = ClockServer()
    forwarder = await started(server, min_interval=30)
    await put(hass, recorder, freezer, POWER, 1)
    await later(hass)
    server.put_ahead(freezer, timedelta(hours=1))
    await put(hass, recorder, freezer, POWER, 2)
    await later(hass)
    server.put_right(freezer)
    # The second within the interval of the first, and of the refused one's
    # value: it is held back, and goes out when the interval is up.
    for value in (3, 2):
        await put(hass, recorder, freezer, POWER, value)
        await later(hass)
    await drain(hass, freezer, 3)

    assert server.values() == [1.0, 3.0, 2.0]
    assert forwarder.stats.dropped_ahead == 1


async def test_after_a_restart_the_refused_are_not_read_back_and_the_rest_is(
    hass: HomeAssistant, started, recorder, freezer
) -> None:
    """Nor does what was missed while the clock was right count as answered for."""
    server = ClockServer()
    forwarder = await started(server)
    await put(hass, recorder, freezer, POWER, 1)
    await later(hass)
    server.put_ahead(freezer, timedelta(hours=1))
    for value in (101, 102, 103):
        await put(hass, recorder, freezer, POWER, value)
        await later(hass)
    server.put_right(freezer)
    await forwarder.async_shutdown()

    missed(hass, recorder, freezer, POWER, 2)
    missed(hass, recorder, freezer, POWER, 3)
    # Until the refused stamps are no longer ahead of anybody's clock.
    freezer.tick(timedelta(hours=3))
    again = await started(server)
    await put(hass, recorder, freezer, POWER, 4)
    await drain(hass, freezer)

    assert server.values() == [1.0, 2.0, 3.0, 4.0]
    assert len(server.refused) == 3
    # Saved with the others, and added once.
    assert again.stats.dropped_ahead == 3
    assert again._ahead == {}, "past it, and forgotten"


async def test_restarted_with_the_clock_still_wrong_nothing_is_sent_again(
    hass: HomeAssistant, started, recorder, freezer
) -> None:
    server = ClockServer()
    forwarder = await started(server)
    await put(hass, recorder, freezer, POWER, 1)
    await later(hass)
    server.put_ahead(freezer, timedelta(hours=1))
    for value in (101, 102):
        await put(hass, recorder, freezer, POWER, value)
        await later(hass)
    await forwarder.async_shutdown()

    freezer.tick(timedelta(minutes=5))
    again = await started(server)
    await drain(hass, freezer, 5)

    assert len(server.refused) == 2
    assert again.stats.dropped_ahead == 2


async def test_a_file_with_nonsense_about_the_clock_still_loads(
    hass: HomeAssistant, started, hass_storage
) -> None:
    from .test_persistence import _seed

    _seed(
        hass_storage,
        clean=True,
        acked={POWER: datetime(2026, 10, 17, 7, tzinfo=UTC).timestamp()},
        ahead={POWER: [["x", 1], 3], DOOR: 7, "sensor.a": [[1.0, 2.0], [5.0, 6.0]]},
        queue=[],
    )
    forwarder = await started(Server())
    assert forwarder._ahead == {"sensor.a": [(1.0, 2.0), (5.0, 6.0)]}


async def test_the_right_time_between_two_wrong_ones_is_still_read_back(
    hass: HomeAssistant, started, recorder, freezer
) -> None:
    """A year ahead once, an hour ahead a month later: what is missed after that is no refusal."""
    server = ClockServer()
    forwarder = await started(server)
    await put(hass, recorder, freezer, POWER, 1)
    await later(hass)
    for value, ahead in ((101, timedelta(days=365)), (102, timedelta(hours=1))):
        server.put_ahead(freezer, ahead)
        await put(hass, recorder, freezer, POWER, value)
        await later(hass)
        server.put_right(freezer)
        freezer.tick(timedelta(days=30))
        await put(hass, recorder, freezer, POWER, value - 99)
        await later(hass)
    assert len(server.refused) == 2
    await forwarder.async_shutdown()

    missed(hass, recorder, freezer, POWER, 6)
    missed(hass, recorder, freezer, POWER, 7)
    freezer.tick(timedelta(hours=1))
    again = await started(server)
    await put(hass, recorder, freezer, POWER, 8)
    await drain(hass, freezer)

    assert server.values() == [1.0, 2.0, 3.0, 6.0, 7.0, 8.0]
    assert again.stats.dropped_ahead == 2


async def test_many_runs_are_joined_where_they_are_nearest(hass: HomeAssistant, started) -> None:
    forwarder = await started(Server())
    for at in range(MAX_AHEAD_SPANS):
        forwarder._remember_ahead(POWER, (at * 1000.0, at * 1000.0 + 10))
    forwarder._remember_ahead(POWER, (3_020.0, 3_030.0))
    forwarder._remember_ahead(POWER, (90_000.0, 90_010.0))
    spans = forwarder._ahead[POWER]
    assert len(spans) == MAX_AHEAD_SPANS
    assert spans[-1] == (90_000.0, 90_010.0), "the newest, which the next may belong to"
    assert forwarder._was_ahead(POWER, 3_015.0)
    assert not forwarder._was_ahead(POWER, 50_000.0)


async def test_a_clock_about_the_limit_is_in_the_log_once_an_hour(
    hass: HomeAssistant, started, recorder, freezer, caplog
) -> None:
    """Taken and refused by turns: an accepted batch does not start the hour anew."""
    server = ClockServer()
    server.put_ahead(freezer, timedelta(seconds=580))
    forwarder = await started(server)
    for value in range(1, 7):
        # On either side of the limit, and each batch answered before the next.
        wrong = timedelta(seconds=640 if value % 2 else 580)
        server.put_ahead(freezer, wrong - server.ahead)
        await put(hass, recorder, freezer, POWER, value)
        await drain(hass, freezer, 3)

    assert forwarder.stats.dropped_ahead == 3
    assert forwarder.stats.sent == 3
    assert caplog.text.count("Home Assistant's clock is ahead") == 1


async def test_a_computed_tags_name_is_said_in_the_log(
    hass: HomeAssistant, entry, started, recorder, freezer, caplog
) -> None:
    """There is no card for it, and the next clean batch clears last_error."""

    class Computed:
        async def async_write(self, body: str) -> WriteResult:
            return WriteResult(
                WriteOutcome.PARTIAL_REFUSED,
                refused_other=1,
                message=f"1 {COMPUTED}; {WRITTEN}",
            )

    forwarder = await started(Computed())
    for value in range(1, 6):
        await put(hass, recorder, freezer, POWER, value)
        await later(hass)

    assert forwarder.stats.dropped_quota == 5
    assert _card(hass, entry) is None
    said = [r for r in caplog.records if "computed tag, which takes none" in r.getMessage()]
    assert len(said) == 1
    assert "sensor.sum" in said[0].getMessage()
