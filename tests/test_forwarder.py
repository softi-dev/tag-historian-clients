"""Batching, throttling, and what happens on each thing the API can answer."""

from __future__ import annotations

import asyncio
import dataclasses
from datetime import timedelta

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import repairs
from custom_components.tag_historian.api import (
    TagHistorianAuthError,
    TagHistorianClient,
    TagHistorianConnectionError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import (
    BATCH_BUFFER_SIZE,
    CONF_API_KEY,
    CONF_HOST,
    DOMAIN,
    ISSUE_DAILY_QUOTA,
    ISSUE_SERVICE_UNAVAILABLE,
    ISSUE_TAG_QUOTA,
    ISSUE_WRITE_FORBIDDEN,
)
from custom_components.tag_historian.forwarder import (
    CONNECTION_RETRY_SECONDS,
    StateForwarder,
)
from custom_components.tag_historian.repairs import issue_id

from .conftest import STUB_QUOTA

WATCHED = ["sensor.house_power", "sensor.outdoor_temperature"]
WRITE_URL = "https://api.taghistorian.com/api/v2/write?precision=s"


class StubClient:
    """Records bodies and answers with a scripted sequence of results."""

    def __init__(self, *results) -> None:
        self.bodies: list[str] = []
        self._results = list(results)

    async def async_write(self, body: str):
        self.bodies.append(body)
        if not self._results:
            return WriteResult(WriteOutcome.OK)
        result = self._results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    @property
    def lines(self) -> list[str]:
        return [line for body in self.bodies for line in body.splitlines()]


@pytest.fixture
def entry(hass: HomeAssistant) -> MockConfigEntry:
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "api.taghistorian.com", CONF_API_KEY: "not-a-real-key"},
        unique_id="11111111-2222-3333-4444-555555555555",
    )
    entry.add_to_hass(hass)
    return entry


@pytest.fixture
def make_forwarder(hass: HomeAssistant, entry: MockConfigEntry):
    """Build forwarders and make sure every one of them is stopped again.

    Home Assistant's test harness fails a test that leaves a timer behind, and
    a forwarder always has one pending while its buffer is non-empty. Stopping
    them here is what a real unload does through ``entry.async_on_unload``.

    These forwarders have no store: the tests in this file are about the wire,
    and a forwarder whose buffer cannot be saved is also the case where the
    shutdown counters must still move. Saving and restoring the buffer, and
    reading gaps back from the recorder, are tests/test_persistence.py.
    """
    built: list[StateForwarder] = []

    def _build(
        _hass, _entry, client, entities=None, min_interval=0, power_interval=None
    ) -> StateForwarder:
        forwarder = StateForwarder(
            _hass,
            _entry,
            client,
            entities if entities is not None else WATCHED,
            min_interval,
            power_interval=power_interval,
        )
        forwarder.async_start()
        built.append(forwarder)
        return forwarder

    yield _build

    for forwarder in built:
        forwarder.async_stop()


async def _tick(hass: HomeAssistant, seconds: float) -> None:
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=seconds))
    await hass.async_block_till_done()


async def _advance(hass: HomeAssistant, freezer, seconds: float) -> None:
    """Move the clock as well as firing the timers.

    ``_tick`` fires whatever is due at a future point but leaves utcnow() where
    it was, which is all the batch timer needs. The repair issues that only
    appear after half an hour are measured against utcnow(), so proving one of
    those needs the clock itself to move.
    """
    freezer.tick(timedelta(seconds=seconds))
    async_fire_time_changed(hass)
    await hass.async_block_till_done()


async def test_a_reading_carries_the_entitys_friendly_name_and_unit(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """So the tag shows what Home Assistant shows, and follows a rename."""
    client = StubClient()
    make_forwarder(hass, entry, client, entities=["sensor.outdoor_temperature"])

    hass.states.async_set(
        "sensor.outdoor_temperature",
        "21.5",
        {"friendly_name": "Outdoor temperature", "unit_of_measurement": "°C"},
    )
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert len(client.lines) == 1
    line = client.lines[0]
    assert line.startswith("°C,domain=sensor,entity_id=outdoor_temperature value=21.5,")
    assert 'friendly_name_str="Outdoor temperature"' in line
    assert 'unit_of_measurement_str="°C"' in line


async def test_readings_are_batched_rather_than_sent_one_by_one(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    client = StubClient()
    make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    hass.states.async_set("sensor.outdoor_temperature", "21.5")
    await hass.async_block_till_done()
    assert client.bodies == []  # nothing yet - the quiet second has not passed

    await _tick(hass, 2)

    assert len(client.bodies) == 1
    assert len(client.lines) == 2


async def test_a_full_buffer_flushes_without_waiting_for_the_timeout(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """A burst must not sit in memory for a second, nor go one request per point."""
    client = StubClient()
    make_forwarder(hass, entry, client)

    for i in range(BATCH_BUFFER_SIZE):
        hass.states.async_set("sensor.house_power", str(i))
    await hass.async_block_till_done()
    await _tick(hass, 0.1)

    assert len(client.bodies) == 1
    assert len(client.lines) == BATCH_BUFFER_SIZE


async def test_unselected_entities_are_never_encoded(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """Nothing outside the selection produces bytes.

    This is the quota-safety property: a Home Assistant install has hundreds of
    entities and the smallest plan holds a handful of tags, so forwarding one
    unselected entity is a tag the user did not agree to spend. The subscription
    is asserted as well as the output, because a filter applied after the
    callback would still pass this test's second half on a quiet system.
    """
    client = StubClient()
    make_forwarder(hass, entry, client, entities=["sensor.house_power"])

    hass.states.async_set("sensor.house_power", "1500")
    hass.states.async_set("sensor.outdoor_temperature", "21.5")
    hass.states.async_set("sensor.phone_battery", "88")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert len(client.lines) == 1
    assert "entity_id=house_power" in client.lines[0]
    assert not any("outdoor_temperature" in line for line in client.lines)
    assert not any("phone_battery" in line for line in client.lines)


async def test_unavailable_states_produce_no_point_at_all(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """A gap, never an invented zero."""
    client = StubClient()
    make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "unavailable")
    hass.states.async_set("sensor.outdoor_temperature", "unknown")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert client.bodies == []


async def test_the_minimum_interval_skips_readings_and_counts_them(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The daily allowance is spent on everything SENT, so throttle at source."""
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client, min_interval=60)

    hass.states.async_set("sensor.house_power", "1500")
    hass.states.async_set("sensor.house_power", "1501")
    hass.states.async_set("sensor.house_power", "1502")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert len(client.lines) == 1
    # The second, replaced by the third - which goes out when the minute is up.
    assert forwarder.stats.dropped_throttled == 1


async def test_422_is_not_retried_and_raises_a_fixable_repair_issue(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """Partial success. Re-sending the body would duplicate what landed."""
    client = StubClient(
        WriteResult(
            WriteOutcome.PARTIAL_TAG_QUOTA,
            skipped_tags=["sensor.outdoor_temperature"],
            dropped_points=1,
            message="1 points dropped: tag quota exceeded (new tags: sensor.outdoor_temperature); points for existing tags were written",
        )
    )
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    hass.states.async_set("sensor.outdoor_temperature", "21.5")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    await _tick(hass, 60)

    assert len(client.bodies) == 1, "a 422 must never be retried"
    assert forwarder.stats.dropped_quota == 1
    assert forwarder.stats.sent == 1

    issue = ir.async_get(hass).async_get_issue(
        DOMAIN, issue_id(entry, ISSUE_TAG_QUOTA)
    )
    assert issue is not None
    assert issue.is_fixable
    assert (
        issue.translation_placeholders["refused_tags"] == "sensor.outdoor_temperature"
    )


async def test_429_backs_off_for_the_retry_after_duration(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The header is honoured, not replaced with a schedule of our own.

    Home Assistant's built-in influxdb integration never reads Retry-After, so
    an over-quota instance drops every batch until UTC midnight. Here a
    one-hour Retry-After means one hour of silence, and then a retry.
    """
    client = StubClient(
        WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=3600, message="daily quota"),
        WriteResult(WriteOutcome.OK),
    )
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert len(client.bodies) == 1

    issue = ir.async_get(hass).async_get_issue(
        DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA)
    )
    assert issue is not None
    assert not issue.is_fixable

    # Well inside the hour the API asked for: still silent, and the reading is
    # still held rather than thrown away.
    await _tick(hass, 600)
    assert len(client.bodies) == 1
    assert forwarder.stats.queued == 1

    # Past it: one retry, and the issue clears on the clean answer.
    await _tick(hass, 3700)
    assert len(client.bodies) == 2
    assert (
        ir.async_get(hass).async_get_issue(DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA))
        is None
    )


# The batch that spent it was taken whole, so the count is past the limit.
FULL = dataclasses.replace(
    STUB_QUOTA, measurements_today=STUB_QUOTA.measurements_per_day_limit + 57
)
LARGER = dataclasses.replace(FULL, measurements_per_day_limit=2 * FULL.measurements_today)


@pytest.mark.parametrize(
    ("answer", "ends"),
    [
        (WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=36000, message="daily quota"), True),
        (WriteResult(WriteOutcome.BACK_PRESSURE, retry_after=600, message="busy"), False),
        (WriteResult(WriteOutcome.UNAVAILABLE, retry_after=600, message="saturated"), False),
        (TagHistorianConnectionError("no route"), False),
        (TagHistorianAuthError("no"), False),
    ],
    ids=["allowance", "back pressure", "unavailable", "no connection", "key refused"],
)
async def test_room_in_the_allowance_ends_the_wait_for_it_and_no_other_wait(
    hass: HomeAssistant, entry, make_forwarder, answer, ends: bool
) -> None:
    """Who moves to a larger plan is not to wait for midnight. Every other wait is for something else."""
    client = StubClient(answer)
    forwarder = make_forwarder(hass, entry, client)
    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert len(client.bodies) == 1

    forwarder.async_quota_read(FULL)
    await _tick(hass, 5)
    assert len(client.bodies) == 1, "the allowance is as spent as it was"

    forwarder.async_quota_read(LARGER)
    await _tick(hass, 5)
    assert len(client.bodies) == (2 if ends else 1)
    if ends:
        assert client.bodies[1] == client.bodies[0], "the reading that was held"
        assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA)) is None


async def test_refused_all_the_same_it_is_tried_once_for_each_look_at_the_allowance(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The next look may show the very same numbers, and it is tried again all the same."""
    spent = WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=36000, message="daily quota")
    client = StubClient(spent, spent, spent)
    forwarder = make_forwarder(hass, entry, client)
    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    for tries in (2, 3, 4):
        forwarder.async_quota_read(LARGER)
        await _tick(hass, 5)
        assert len(client.bodies) == tries
        await _tick(hass, 800)
        assert len(client.bodies) == tries, "and no more until the next look"
    assert forwarder.stats.queued == 0


async def test_with_room_again_the_card_goes_also_when_the_write_gets_no_answer(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    client = StubClient(
        WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=36000, message="daily quota"),
        TagHistorianConnectionError("no route"),
    )
    forwarder = make_forwarder(hass, entry, client)
    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    issues, card = ir.async_get(hass), (DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA))
    assert issues.async_get_issue(*card) is not None
    forwarder.async_quota_read(LARGER)
    await _tick(hass, 5)
    assert len(client.bodies) == 2
    assert issues.async_get_issue(*card) is None


NOT_ALL_TAKEN = {
    "no room for a tag": WriteResult(
        WriteOutcome.PARTIAL_TAG_QUOTA, skipped_tags=["one"], dropped_points=1
    ),
    "some refused": WriteResult(WriteOutcome.PARTIAL_REFUSED, message="partial"),
    "all ahead of the clock": WriteResult(WriteOutcome.ALL_AHEAD, message="ahead"),
}


@pytest.mark.parametrize("answer", NOT_ALL_TAKEN.values(), ids=NOT_ALL_TAKEN)
async def test_a_card_that_says_that_nothing_is_taken_goes_though_some_are_refused(
    hass: HomeAssistant, entry, make_forwarder, answer: WriteResult
) -> None:
    """With more entities than tags every batch can be answered like that, for months."""
    client = StubClient(answer)
    make_forwarder(hass, entry, client)
    repairs.async_raise_daily_quota_issue(hass, entry, 3600)
    repairs.async_raise_forbidden_issue(hass, entry, "no")
    repairs.async_maybe_raise_unavailable_issue(hass, entry, 7200)
    repairs.async_raise_tag_quota_issue(hass, entry, ["one"], 1)
    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert len(client.bodies) == 1
    left = {kind for _, kind in ir.async_get(hass).issues}
    assert left == {issue_id(entry, ISSUE_TAG_QUOTA)}, "that one is as true as it was"


async def test_how_long_nothing_was_taken_is_counted_from_the_last_that_was(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """Also when some of it was refused. The card said 111 minutes after two of them."""
    busy = WriteResult(WriteOutcome.UNAVAILABLE, retry_after=60, message="busy")
    client = StubClient(busy, NOT_ALL_TAKEN["no room for a tag"], busy)
    make_forwarder(hass, entry, client)
    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _advance(hass, freezer, 5)
    await _advance(hass, freezer, 70)
    assert len(client.bodies) == 2
    await _advance(hass, freezer, 3600)
    hass.states.async_set("sensor.house_power", "1600")
    await hass.async_block_till_done()
    await _advance(hass, freezer, 5)
    assert len(client.bodies) == 3
    issues = ir.async_get(hass)
    assert issues.async_get_issue(DOMAIN, issue_id(entry, ISSUE_SERVICE_UNAVAILABLE)) is None


async def test_a_look_at_the_allowance_leaves_a_batch_alone_that_is_on_its_way(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """A stop waits for that very request. It is not to wait for another one that does nothing."""
    answer = asyncio.Event()

    class Slow(StubClient):
        async def async_write(self, body: str):
            result = await super().async_write(body)
            if len(self.bodies) > 1:
                await answer.wait()
            return result

    client = Slow(WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=36000, message="daily quota"))
    forwarder = make_forwarder(hass, entry, client)
    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    forwarder.async_quota_read(LARGER)
    await asyncio.sleep(0)
    on_its_way = forwarder._flush_task
    assert len(client.bodies) == 2
    hass.states.async_set("sensor.outdoor_temperature", "3")
    await asyncio.sleep(0)
    forwarder.async_quota_read(LARGER)
    await asyncio.sleep(0)
    assert forwarder._flush_task is on_its_way
    answer.set()
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert forwarder.stats.queued == 0
    assert len(client.bodies) == 3


async def test_a_look_at_the_allowance_after_the_stop_sends_nothing(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    client = StubClient(WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=36000, message="spent"))
    forwarder = make_forwarder(hass, entry, client)
    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    await forwarder.async_shutdown()
    tries = len(client.bodies)
    forwarder.async_quota_read(LARGER)
    await _tick(hass, 5)
    assert len(client.bodies) == tries


async def test_503_requeues_and_stays_quiet_until_it_persists(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """A blip that clears itself is not something to wake anyone for."""
    client = StubClient(
        WriteResult(WriteOutcome.UNAVAILABLE, retry_after=5, message="saturated"),
        WriteResult(WriteOutcome.OK),
    )
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert forwarder.stats.queued == 1
    assert not ir.async_get(hass).issues

    await _tick(hass, 10)
    assert len(client.bodies) == 2
    assert forwarder.stats.sent == 1


async def test_403_surfaces_the_apis_own_message_verbatim(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The API already tells the user what to do; paraphrasing it would be a
    fifth customer-facing surface that can drift out of step with the code."""
    message = (
        "Confirm your email address to keep writing data. Your account was "
        "created more than 7 days ago and the address has not been confirmed."
    )
    client = StubClient(WriteResult(WriteOutcome.FORBIDDEN, message=message))
    make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    issue = ir.async_get(hass).async_get_issue(
        DOMAIN, issue_id(entry, ISSUE_WRITE_FORBIDDEN)
    )
    assert issue is not None
    assert issue.translation_placeholders["message"] == message


async def test_401_starts_reauth_rather_than_raising_an_issue(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """A revoked key needs a screen that can accept a new one."""
    client = StubClient(TagHistorianAuthError("revoked"))
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    flows = hass.config_entries.flow.async_progress_by_handler(DOMAIN)
    assert [flow["context"]["source"] for flow in flows] == ["reauth"]
    # The reading is kept: it will be sent once a working key is supplied.
    assert forwarder.stats.queued == 1


async def test_a_connection_error_keeps_the_batch_and_retries(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    client = StubClient(TagHistorianConnectionError("dns"), WriteResult(WriteOutcome.OK))
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert forwarder.stats.queued == 1

    await _tick(hass, 60)
    assert forwarder.stats.sent == 1
    assert forwarder.stats.queued == 0


async def test_a_host_that_does_not_answer_raises_no_card_and_says_why(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """Nothing answered, so there is no wait to honour and nothing for a card.

    The README's promise: tried again half a minute after each failed attempt
    however long it lasts, no card, and the readings dropped sensor's
    last_error says why (test_api: a timeout says so in words too).
    """
    client = StubClient(*[TagHistorianConnectionError("no answer within 10 seconds")] * 50)
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _advance(hass, freezer, 2)
    for _ in range(4):
        await _advance(hass, freezer, 600)

    assert len(client.bodies) == 5
    assert not ir.async_get(hass).issues
    assert forwarder.stats.last_error == "no answer within 10 seconds"
    assert forwarder.stats.queued == 1


@pytest.mark.parametrize(
    "outcome", [WriteOutcome.UNAVAILABLE, WriteOutcome.BACK_PRESSURE]
)
async def test_an_answer_that_names_no_wait_is_not_asked_again_every_second(
    hass: HomeAssistant, entry, make_forwarder, outcome
) -> None:
    """Tag Historian always names a wait. A 503 or 429 with no Retry-After, or
    a 0, is a gateway's in its place, and is waited out like no answer at all
    rather than asked again every second for as long as the outage lasts."""
    client = StubClient(WriteResult(outcome, retry_after=0), WriteResult(WriteOutcome.OK))
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert len(client.bodies) == 1

    await _tick(hass, CONNECTION_RETRY_SECONDS - 5)
    assert len(client.bodies) == 1, "not asked again a second later"

    await _tick(hass, CONNECTION_RETRY_SECONDS + 5)
    assert len(client.bodies) == 2
    assert forwarder.stats.sent == 1
    assert forwarder.stats.queued == 0


@pytest.mark.parametrize("status", [502, 504])
async def test_a_gateway_answering_in_tag_historians_place_holds_the_batch(
    hass: HomeAssistant, entry, make_forwarder, aioclient_mock, status, freezer
) -> None:
    """With the real client: a 502 or 504 is a host that cannot be reached, so
    the readings are held and sent once it answers - never dropped as refused."""
    client = TagHistorianClient(
        async_get_clientsession(hass), "api.taghistorian.com", "not-a-real-key"
    )
    aioclient_mock.post(WRITE_URL, status=status, text="<html>Bad Gateway</html>")
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert forwarder.stats.queued == 1
    assert forwarder.stats.dropped_quota == 0
    assert forwarder.stats.last_error == f"write answered {status}"
    assert not ir.async_get(hass).issues

    aioclient_mock.clear_requests()
    aioclient_mock.post(WRITE_URL, status=204)
    # It may have reached the API behind the gateway, so that is asked first.
    aioclient_mock.get(
        "https://api.taghistorian.com/api/tags?take=1000&skip=0",
        json={"totalCount": 0, "tags": []},
    )
    # And when it says it has nothing, again: the gateway may hand it over late.
    for _ in range(5):
        freezer.tick(CONNECTION_RETRY_SECONDS + 1)
        await _tick(hass, 0)

    assert forwarder.stats.sent == 1
    assert forwarder.stats.queued == 0


async def test_a_clean_write_clears_the_issues_it_raised(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """An issue that outlives its cause trains people to ignore the panel."""
    client = StubClient(
        WriteResult(
            WriteOutcome.PARTIAL_TAG_QUOTA,
            skipped_tags=["sensor.outdoor_temperature"],
            dropped_points=1,
            message="1 points dropped: tag quota exceeded (new tags: sensor.outdoor_temperature)",
        ),
        WriteResult(WriteOutcome.OK),
    )
    make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id(entry, ISSUE_TAG_QUOTA))

    hass.states.async_set("sensor.house_power", "1600")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert (
        ir.async_get(hass).async_get_issue(DOMAIN, issue_id(entry, ISSUE_TAG_QUOTA))
        is None
    )


async def test_an_empty_selection_subscribes_to_nothing(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The opposite reading would put a small plan over quota in one second."""
    client = StubClient()
    make_forwarder(hass, entry, client, entities=[])

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert client.bodies == []


# --------------------------------------------------------------------------
# D3 - what a 422 actually costs
# --------------------------------------------------------------------------


async def test_a_422_counts_the_points_the_api_dropped_not_the_tag_names(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The 422 body opens with the number, and the number is POINTS.

    A batch of six lines, two entities refused, three lines each. Counting
    ``len(skipped_tags)`` gives 2 dropped and 4 sent - so four readings that
    reached nothing are reported as delivered, and the counter that exists to
    make a loss visible is the thing hiding it.
    """
    client = StubClient(
        WriteResult(
            WriteOutcome.PARTIAL_TAG_QUOTA,
            skipped_tags=["sensor.outdoor_temperature"],
            dropped_points=3,
            message=(
                "3 points dropped: tag quota exceeded "
                "(new tags: sensor.outdoor_temperature); "
                "points for existing tags were written"
            ),
        )
    )
    forwarder = make_forwarder(hass, entry, client)

    for value in ("1500", "1501", "1502"):
        hass.states.async_set("sensor.house_power", value)
    for value in ("21.5", "21.6", "21.7"):
        hass.states.async_set("sensor.outdoor_temperature", value)
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert len(client.lines) == 6
    # Three points refused, three delivered. Counting names would say 1 and 5.
    assert forwarder.stats.dropped_quota == 3
    assert forwarder.stats.sent == 3
    assert forwarder.stats.dropped_quota + forwarder.stats.sent == 6


async def test_a_422_we_cannot_read_is_counted_as_a_total_loss(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The prose scrape failing must not report the batch as delivered.

    ``refused = 0`` meant ``sent += len(batch)``: a total loss reported as
    complete success, which is the exact failure mode the counters exist to
    rule out. Overstating a loss is visible and gets asked about.
    """
    client = StubClient(
        WriteResult(
            WriteOutcome.PARTIAL_TAG_QUOTA,
            skipped_tags=[],
            dropped_points=None,
            message="some future wording nobody parsed",
        )
    )
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    hass.states.async_set("sensor.outdoor_temperature", "21.5")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert forwarder.stats.sent == 0
    assert forwarder.stats.dropped_quota == 2


# --------------------------------------------------------------------------
# D4 - the two 429s
# --------------------------------------------------------------------------


async def test_back_pressure_never_raises_the_daily_quota_card(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """A five-second hiccup of ours is not a billing event of theirs.

    ``InfluxWriteController`` answers 429 for write-buffer back-pressure with
    Retry-After around five seconds. Routed to the daily-quota card that
    rendered "your account has used its reading allowance for today", "resets
    in about 1 hour" - because max(1, round(7/3600)) is 1 - and a link to the
    pricing page.
    """
    client = StubClient(
        WriteResult(
            WriteOutcome.BACK_PRESSURE,
            retry_after=7,
            message="write buffer fair-share exceeded; retry after 7s",
        ),
        WriteResult(WriteOutcome.OK),
    )
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    registry = ir.async_get(hass)
    assert registry.async_get_issue(DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA)) is None
    # And nothing else either: it has not lasted long enough to be worth a card.
    assert not registry.issues

    # The reading is held, the header is honoured, and it goes on the retry.
    assert forwarder.stats.queued == 1
    await _tick(hass, 10)
    assert forwarder.stats.sent == 1


async def test_back_pressure_that_persists_becomes_the_busy_card_not_the_quota_one(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """Half an hour of it is worth saying - and still not about the plan."""
    client = StubClient(
        *[
            WriteResult(
                WriteOutcome.BACK_PRESSURE,
                retry_after=7,
                message="write buffer fair-share exceeded; retry after 7s",
            )
            for _ in range(50)
        ]
    )
    make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _advance(hass, freezer, 2)
    for _ in range(4):
        await _advance(hass, freezer, 600)

    registry = ir.async_get(hass)
    assert registry.async_get_issue(DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA)) is None
    issue = registry.async_get_issue(DOMAIN, issue_id(entry, ISSUE_SERVICE_UNAVAILABLE))
    assert issue is not None
    assert not issue.is_fixable
    # No pricing link, because there is nothing to buy that fixes our buffer.
    assert issue.learn_more_url is None


# --------------------------------------------------------------------------
# D9 - a key that will never work again
# --------------------------------------------------------------------------


async def test_a_revoked_key_pauses_instead_of_retrying_at_full_rate(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """Reauth needs a person; retrying meanwhile is a request per reading.

    Every other retryable outcome pauses. This one requeued and went straight
    back round, so a busy house hammered a dead credential at the rate of its
    own state changes for as long as nobody looked at the notification.
    """
    client = StubClient(*[TagHistorianAuthError("revoked")] * 50)
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert len(client.bodies) == 1

    # More readings arrive; none of them provokes another attempt.
    for value in ("1501", "1502", "1503"):
        hass.states.async_set("sensor.house_power", value)
        await hass.async_block_till_done()
        await _tick(hass, 2)

    assert len(client.bodies) == 1, "paused, not spinning"
    assert forwarder.stats.queued == 4

    # And it does come back, once the pause is over.
    await _tick(hass, CONNECTION_RETRY_SECONDS + 5)
    assert len(client.bodies) == 2


# --------------------------------------------------------------------------
# D2 - the buffer at shutdown
# --------------------------------------------------------------------------


async def test_the_buffer_is_flushed_when_the_forwarder_shuts_down(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """An options change, the repair flow and a restart all arrive here.

    All three used to drop up to MAX_QUEUE_LENGTH readings with no counter
    moving anywhere - and the repair flow is REACHED by being over quota, so
    the backlog is at its largest exactly when it was thrown away.
    """
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    hass.states.async_set("sensor.outdoor_temperature", "21.5")
    await hass.async_block_till_done()
    assert client.bodies == [], "still inside the batch window"

    await forwarder.async_shutdown()

    assert len(client.lines) == 2
    assert forwarder.stats.sent == 2
    assert forwarder.stats.queued == 0
    assert forwarder.stats.dropped_shutdown == 0


async def test_stopping_home_assistant_flushes_the_buffer(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The stop path, not just the unload path.

    ``hass.async_stop()`` and not ``hass.bus.async_fire(...STOP)``. Firing the
    event by hand is what this test used to do, and it is why the stop path
    looked covered while it was cancelling writes: the event on its own skips
    the stage that cancels every background task, which is the only part of a
    real stop that can hurt. See tests/test_init.py, G5, for the batch on the
    wire; this one is about the buffer behind it.
    """
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()

    await hass.async_stop()

    assert len(client.lines) == 1
    assert forwarder.stats.sent == 1


async def test_what_cannot_be_flushed_on_shutdown_is_counted(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """A buffer that cannot be saved may be lost, never lost quietly.

    With a store (always, in Home Assistant) these readings are saved and sent
    after the restart - tests/test_persistence.py. Without one, or when the
    save fails, this is the counter that moves.

    The README's promise is that if data is missing there is always a counter
    that moved, and this is the case that made it false.
    """
    client = StubClient(*[TagHistorianConnectionError("down")] * 10)
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    hass.states.async_set("sensor.outdoor_temperature", "21.5")
    await hass.async_block_till_done()

    await forwarder.async_shutdown()

    assert forwarder.stats.sent == 0
    assert forwarder.stats.dropped_shutdown == 2
    assert forwarder.stats.queued == 0
    assert "lost on shutdown" in forwarder.stats.last_error


async def test_a_write_that_comes_back_after_the_shutdown_is_still_counted(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The last hole in the invariant, found by reading the README again.

    A write can outlive the bounded wait and then answer "not taken, try
    again" - a socket error, a 503, a daily-quota 429. Every one of those
    requeues, and requeueing after the final flush has already run puts the
    readings into a buffer that nothing will ever drain: no counter, no log,
    and a queued count that quietly climbs on an object Home Assistant has
    already let go of.
    """
    client = StubClient(WriteResult(WriteOutcome.UNAVAILABLE, retry_after=5))
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    hass.states.async_set("sensor.outdoor_temperature", "21.5")
    await hass.async_block_till_done()

    # The shutdown has been and gone with the buffer empty...
    await forwarder.async_shutdown()
    assert forwarder.stats.dropped_shutdown == 2

    # ...and now a straggler asks for its batch to be put back.
    forwarder._requeue(["a", "b", "c"])

    assert forwarder.stats.queued == 0, "there is nothing left to drain it"
    assert forwarder.stats.dropped_shutdown == 5


# --------------------------------------------------------------------------
# G4 - a word is a reading only where the domain says so
# --------------------------------------------------------------------------

HOUSE_MODES = ("home", "night", "away", "guest")


async def test_a_multi_state_text_sensor_stores_nothing_and_says_so(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """One point out of four state changes is not a series, it is a trap.

    ``sensor.house_mode`` cycles home/night/away/guest. "home" was in the
    on/off table, so the sensor wrote a lone 1.0 for that one state and
    nothing for the other three - and ``_handle_state_change`` returned early
    on "there was no reading to lose", so no counter moved either. The
    customer spent a tag on a chart that is one dot, and nothing anywhere said
    why.

    Now: nothing is written at all, all four changes are counted, and the
    entity is named where a person can find it.
    """
    client = StubClient()
    forwarder = make_forwarder(
        hass, entry, client, entities=["sensor.house_mode"]
    )

    for mode in HOUSE_MODES:
        hass.states.async_set("sensor.house_mode", mode)
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert client.bodies == [], "a lone 1.0 for 'home' is worse than nothing"
    assert forwarder.stats.sent == 0
    # Four state changes, four readings this integration could not store, four
    # counted. Not zero, which is what the silence looked like.
    assert forwarder.stats.dropped_not_numeric == 4
    assert forwarder.stats.unstorable_entities == ["sensor.house_mode"]


async def test_the_unstorable_log_line_says_which_kind_of_unstorable_it_is(
    hass: HomeAssistant, entry, make_forwarder, caplog
) -> None:
    """Two different reasons reach the same counter, and the log has to tell.

    ``climate.living_room`` at ``heat`` is a domain where no word is ever
    stored. ``cover.garage`` at ``opening`` is a domain where two words are -
    open and closed, which is the series the customer is already looking at -
    and this was neither of them. One line was being printed for both, and for
    the cover it said ``cover`` "is not a domain where that word is a two-state
    signal", which contradicts the chart on the same screen.
    """
    client = StubClient()
    forwarder = make_forwarder(
        hass, entry, client, entities=["cover.garage", "climate.living_room"]
    )

    hass.states.async_set("cover.garage", "opening")
    hass.states.async_set("climate.living_room", "heat")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert client.bodies == []
    assert forwarder.stats.dropped_not_numeric == 2

    cover = next(line for line in caplog.messages if "cover.garage" in line)
    climate = next(line for line in caplog.messages if "climate.living_room" in line)

    assert "not one of the words that count as a two-state signal for cover" in cover
    assert "cover is not a domain" not in cover
    assert "climate is not a domain where a word can be a two-state signal" in climate


async def test_a_genuine_two_state_signal_still_works(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The gate must not have cost the case it was protecting.

    A binary_sensor IS on/off - that is the whole domain - so a heat pump's
    duty cycle is exactly the 1/0 series a historian is for, and it is one of
    the reasons this integration offers binary sensors at all.
    """
    client = StubClient()
    forwarder = make_forwarder(
        hass,
        entry,
        client,
        entities=["binary_sensor.heat_pump_running", "cover.garage", "light.hall"],
    )

    hass.states.async_set("binary_sensor.heat_pump_running", "on")
    hass.states.async_set("binary_sensor.heat_pump_running", "off")
    hass.states.async_set("cover.garage", "open")
    hass.states.async_set("light.hall", "on")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert len(client.lines) == 4
    assert forwarder.stats.sent == 4
    assert forwarder.stats.dropped_not_numeric == 0
    values = [line.split("value=")[1].split(" ")[0] for line in client.lines]
    assert values == ["1.0", "0.0", "1.0", "1.0"]


async def test_an_unavailable_sensor_is_still_a_gap_and_not_a_loss(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The two reasons for storing nothing must not be counted as one.

    ``unavailable`` is Home Assistant saying it has nothing to report, and a
    gap in the chart is the honest record of that - counting it as a dropped
    reading would put a permanently climbing number in front of anybody whose
    sensor sleeps overnight.
    """
    client = StubClient()
    forwarder = make_forwarder(
        hass, entry, client, entities=["sensor.house_power"]
    )

    hass.states.async_set("sensor.house_power", "unavailable")
    hass.states.async_set("sensor.house_power", "unknown")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert client.bodies == []
    assert forwarder.stats.dropped_not_numeric == 0

    # ...and a state that IS something is counted, from the same sensor.
    hass.states.async_set("sensor.house_power", "1500 W")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert forwarder.stats.dropped_not_numeric == 1


async def test_a_bare_sensor_reporting_a_number_is_untouched(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """The domain gate is about WORDS. A template sensor is why bare sensors
    are offered in the first place, and they mostly report numbers."""
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client, entities=["sensor.tariff"])

    hass.states.async_set("sensor.tariff", "1.42")
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert forwarder.stats.sent == 1
    assert forwarder.stats.dropped_not_numeric == 0


async def test_a_shutdown_during_a_quota_pause_still_counts_the_backlog(
    hass: HomeAssistant, entry, make_forwarder
) -> None:
    """A daily-quota pause can hold hours of readings. They still go somewhere."""
    client = StubClient(
        WriteResult(
            WriteOutcome.DAILY_QUOTA,
            retry_after=3600,
            message="daily measurement quota exceeded",
        ),
        *[
            WriteResult(
                WriteOutcome.DAILY_QUOTA,
                retry_after=3600,
                message="daily measurement quota exceeded",
            )
            for _ in range(5)
        ],
    )
    forwarder = make_forwarder(hass, entry, client)

    hass.states.async_set("sensor.house_power", "1500")
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert forwarder.stats.queued == 1

    await forwarder.async_shutdown()

    assert forwarder.stats.dropped_shutdown == 1
    assert forwarder.stats.queued == 0


# --------------------------------------------------------------------------
# The trailing send: no entity ends on a reading it is already past
# --------------------------------------------------------------------------

METER = "sensor.energy_meter"
METER_ATTRIBUTES = {"state_class": "total_increasing", "unit_of_measurement": "kWh"}


def _sent(client: StubClient) -> list[tuple[str, int]]:
    """(value, timestamp) of every line sent, in order."""
    return [
        (line.split(" ")[1].split(",")[0].removeprefix("value="), int(line.rsplit(" ", 1)[1]))
        for line in client.lines
    ]


async def test_a_meters_newest_reading_the_interval_held_back_goes_out_when_it_is_up(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """A burst ends on the reading the meter really ended on, at its own time."""
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client, entities=[METER], min_interval=60)
    start = dt_util.utcnow()

    hass.states.async_set(METER, "10.0", METER_ATTRIBUTES)
    freezer.tick(timedelta(seconds=5))
    hass.states.async_set(METER, "10.1", METER_ATTRIBUTES)
    freezer.tick(timedelta(seconds=5))
    hass.states.async_set(METER, "10.2", METER_ATTRIBUTES)  # then quiet
    await hass.async_block_till_done()
    await _tick(hass, 2)
    assert [value for value, _ in _sent(client)] == ["10.0"], "inside the interval: held"

    await _advance(hass, freezer, 55)
    await _tick(hass, 2)

    assert _sent(client) == [
        ("10.0", int(start.timestamp())),
        ("10.2", int(start.timestamp()) + 10),
    ], "the newest held reading, with its own time"
    assert forwarder.stats.dropped_throttled == 1, "10.1, replaced before it went out"
    assert 'state_class_str="total_increasing"' in client.lines[-1]


async def test_a_held_reading_whose_timer_is_late_goes_before_the_newer_one(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client, entities=[METER], min_interval=60)

    hass.states.async_set(METER, "10.0", METER_ATTRIBUTES)
    freezer.tick(timedelta(seconds=30))
    hass.states.async_set(METER, "10.1", METER_ATTRIBUTES)  # held
    freezer.tick(timedelta(seconds=40))
    # 70 s after the first: the one held back was due at 60, and stood until now.
    hass.states.async_set(METER, "10.3", METER_ATTRIBUTES)
    await hass.async_block_till_done()
    await _advance(hass, freezer, 120)
    await _tick(hass, 2)

    assert [value for value, _ in _sent(client)] == ["10.0", "10.1", "10.3"]
    assert forwarder.stats.dropped_throttled == 0


async def test_a_meter_sends_at_most_one_reading_per_interval_trailing_ones_included(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """The rate the review screen's arithmetic promises holds for meters too."""
    client = StubClient()
    make_forwarder(hass, entry, client, entities=[METER], min_interval=60)

    for second in range(0, 600, 5):  # a reading every 5 s for ten minutes
        hass.states.async_set(METER, str(10 + second / 1000), METER_ATTRIBUTES)
        await hass.async_block_till_done()
        await _advance(hass, freezer, 5)
    await _advance(hass, freezer, 120)
    await _tick(hass, 2)

    assert len(client.lines) <= 600 // 60 + 1


async def test_the_export_that_stops_between_two_intervals_is_not_left_on_its_last_watts(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """Both directions of a meter read about every ten seconds, with the jitter such a source has.

    The 0 that ends the export comes 9.9 s after the reading before it and is
    the last one for a long time, because Home Assistant says nothing of a state
    that stays.
    """
    client = StubClient()
    export, imported = "sensor.grid_export", "sensor.grid_import"
    forwarder = make_forwarder(hass, entry, client, entities=[export, imported], min_interval=10)
    start = dt_util.utcnow()

    for at, sold, bought in [
        (0.0, "1200", "0"),
        (20.0, "1180", "0"),
        (40.0, "900", "0"),
        (50.1, "860", "0"),
        (60.0, "0", "310"),
        (70.1, "0", "420"),
        (100.0, "0", "505"),
    ]:
        while (dt_util.utcnow() - start).total_seconds() < at - 0.05:
            await _advance(hass, freezer, 0.05)
        hass.states.async_set(export, sold, POWER_ATTRIBUTES)
        hass.states.async_set(imported, bought, POWER_ATTRIBUTES)
        await hass.async_block_till_done()
    await _advance(hass, freezer, 14 * 3600)
    await _tick(hass, 2)

    assert _values_of(client, export) == ["1200.0", "1180.0", "900.0", "860.0", "0.0"]
    assert _values_of(client, imported) == ["0.0", "310.0", "420.0", "505.0"]
    zero = [line for line in client.lines if "grid_export" in line][-1]
    assert int(zero.rsplit(" ", 1)[1]) - int(start.timestamp()) in (59, 60), "its own time"
    assert forwarder.stats.dropped_throttled == 0


@pytest.mark.parametrize(
    ("entity_id", "first", "last", "value"),
    [
        ("binary_sensor.back_door", "on", "off", "0.0"),
        ("sensor.outdoor_temperature", "21.5", "21.6", "21.6"),
        ("sensor.house_power", "860", "0", "0.0"),
    ],
)
async def test_whatever_it_is_its_last_reading_is_sent(
    hass: HomeAssistant, entry, make_forwarder, freezer, entity_id, first, last, value
) -> None:
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client, entities=[entity_id], min_interval=60)

    hass.states.async_set(entity_id, first)
    freezer.tick(timedelta(seconds=5))
    hass.states.async_set(entity_id, last)
    await hass.async_block_till_done()
    await _advance(hass, freezer, 54)
    await _tick(hass, 0)
    assert len(client.lines) == 1, "not before the interval is up"
    await _advance(hass, freezer, 2)
    await _tick(hass, 2)

    assert _values_of(client, entity_id)[-1] == value
    assert len(client.lines) == 2
    assert forwarder.stats.dropped_throttled == 0


async def test_a_value_that_comes_back_within_the_interval_costs_nothing(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """What was sent last is what Tag Historian is on already; only an attribute changed."""
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client, entities=["sensor.house_power"], min_interval=60)

    for value, battery in (("1500", 90), ("1500", 89), ("1600", 89), ("1500", 89), ("1500", 88)):
        hass.states.async_set("sensor.house_power", value, {"battery": battery})
        freezer.tick(timedelta(seconds=5))
    await hass.async_block_till_done()
    await _advance(hass, freezer, 120)
    await _tick(hass, 2)

    assert [value for value, _ in _sent(client)] == ["1500.0"]
    assert forwarder.stats.dropped_throttled == 4


async def test_a_source_a_hair_faster_than_the_interval_is_sent_whole_and_never_faster(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """Every 9.9 s against an interval of 10: every other reading was dropped."""
    client = StubClient()
    make_forwarder(hass, entry, client, entities=["sensor.house_power"], min_interval=10)

    for number in range(30):
        hass.states.async_set("sensor.house_power", str(number))
        await hass.async_block_till_done()
        for _ in range(3):
            await _advance(hass, freezer, 3.3)
    await _advance(hass, freezer, 60)
    await _tick(hass, 2)

    values = [float(value) for value, _ in _sent(client)]
    assert 20 <= len(values) <= 30 * 9.9 // 10 + 2
    assert values[-1] == 29
    assert values == sorted(set(values))


async def test_the_day_is_never_more_than_the_review_screen_says(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """A thousand changes of every kind of spacing: one reading per interval and entity at most."""
    import random

    dice = random.Random(7)
    client = StubClient()
    make_forwarder(
        hass, entry, client, entities=["sensor.house_power"], min_interval=10, power_interval=2
    )
    seconds = 0.0
    for number in range(1000):
        hass.states.async_set("sensor.house_power", str(number), POWER_ATTRIBUTES)
        await hass.async_block_till_done()
        step = dice.choice([0.1, 0.5, 1.0, 1.9, 1.99, 2.0, 3.0, 7.0])
        seconds += step
        await _advance(hass, freezer, step)
    await _advance(hass, freezer, 10)
    await _tick(hass, 2)

    assert len(client.lines) <= (seconds + 10) // 2 + 1
    assert _values_of(client, "sensor.house_power")[-1] == "999.0"


async def test_a_held_reading_follows_the_power_interval_as_it_changes(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """The plan no longer fits while one is held back: it goes out at the new pace."""
    client = StubClient()
    forwarder = make_forwarder(
        hass, entry, client, entities=["sensor.house_power"], min_interval=10, power_interval=2
    )
    hass.states.async_set("sensor.house_power", "860", POWER_ATTRIBUTES)
    freezer.tick(timedelta(seconds=1))
    hass.states.async_set("sensor.house_power", "0", POWER_ATTRIBUTES)
    await hass.async_block_till_done()
    forwarder.set_power_interval(None)
    await _advance(hass, freezer, 5)
    await _tick(hass, 0)
    assert _values_of(client, "sensor.house_power") == ["860.0"]
    forwarder.set_power_interval(2)
    await _advance(hass, freezer, 1)
    await _tick(hass, 2)
    assert _values_of(client, "sensor.house_power") == ["860.0", "0.0"]


async def test_two_thousand_entities_hold_one_reading_and_one_timer_each(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    client = StubClient()
    entities = [f"sensor.number_{n}" for n in range(2000)]
    forwarder = make_forwarder(hass, entry, client, entities=entities, min_interval=60)
    for value in range(4):
        for entity_id in entities:
            hass.states.async_set(entity_id, str(value))
        await hass.async_block_till_done()
        freezer.tick(timedelta(seconds=1))
    assert len(forwarder._trailing) == len(forwarder._trailing_timers) == 2000

    await _advance(hass, freezer, 60)
    for _ in range(5):
        await _advance(hass, freezer, 2)

    assert len(client.lines) == 4000
    assert not forwarder._trailing and not forwarder._trailing_timers
    assert forwarder.stats.dropped_throttled == 4000
    assert {line.split("value=")[1].split(" ")[0].split(",")[0] for line in client.lines} == {
        "0.0",
        "3.0",
    }


async def test_a_meters_held_reading_goes_with_the_last_flush_on_shutdown(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client, entities=[METER], min_interval=60)

    hass.states.async_set(METER, "10.0", METER_ATTRIBUTES)
    freezer.tick(timedelta(seconds=5))
    hass.states.async_set(METER, "10.1", METER_ATTRIBUTES)
    await hass.async_block_till_done()

    await forwarder.async_shutdown()

    assert [value for value, _ in _sent(client)] == ["10.0", "10.1"]
    assert forwarder.stats.dropped_throttled == 0


# --------------------------------------------------------------------------
# Power sensors more often (const.CONF_FAST_POWER)
# --------------------------------------------------------------------------

POWER_ATTRIBUTES = {"device_class": "power", "state_class": "measurement", "unit_of_measurement": "W"}
TEMPERATURE_ATTRIBUTES = {"device_class": "temperature", "state_class": "measurement"}


def _values_of(client: StubClient, entity: str) -> list[str]:
    """The values sent for one entity, in order, as the wire carries them."""
    name = entity.split(".", 1)[1]
    return [
        line.split(" value=")[1].split(" ")[0].split(",")[0]
        for line in client.lines
        if f"entity_id={name}" in line
    ]


async def test_a_power_sensor_is_sent_more_often_when_asked_and_nothing_else_is(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """Two seconds for a sensor Home Assistant says measures power in W; the minimum for the rest."""
    client = StubClient()
    forwarder = make_forwarder(hass, entry, client, min_interval=10, power_interval=2)

    for second, watts in enumerate(["1500", "1510", "4500", "4510", "4520", "4530", "1500"]):
        hass.states.async_set("sensor.house_power", watts, POWER_ATTRIBUTES)
        hass.states.async_set("sensor.outdoor_temperature", f"21.{second}", TEMPERATURE_ATTRIBUTES)
        freezer.tick(timedelta(seconds=1))
    await hass.async_block_till_done()
    await _tick(hass, 2)

    # Readings a second apart: every other one of the power sensor's, one of the temperature's.
    assert _values_of(client, "sensor.house_power") == ["1500.0", "4500.0", "4520.0", "1500.0"]
    assert _values_of(client, "sensor.outdoor_temperature") == ["21.0"]
    # The power sensor's three, and five of the temperature's: its sixth is held for the ten
    # seconds to be up.
    assert forwarder.stats.dropped_throttled == 3 + 5


async def test_without_the_option_a_power_sensor_keeps_the_minimum_interval(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """Off by default: an entry from before the option sends exactly what it sent."""
    client = StubClient()
    make_forwarder(hass, entry, client, min_interval=10)

    for watts in ["1500", "4500", "4510", "1500"]:
        hass.states.async_set("sensor.house_power", watts, POWER_ATTRIBUTES)
        freezer.tick(timedelta(seconds=3))
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert _values_of(client, "sensor.house_power") == ["1500.0"]


@pytest.mark.parametrize(
    "attributes",
    [
        {"device_class": "power", "unit_of_measurement": "VA"},
        {"device_class": "energy", "unit_of_measurement": "kWh", "state_class": "measurement"},
        {"unit_of_measurement": "W"},
        {},
    ],
)
async def test_only_what_home_assistant_calls_power_in_watts_is_sent_more_often(
    hass: HomeAssistant, entry, make_forwarder, freezer, attributes
) -> None:
    """By device class AND unit, never by the entity's name."""
    client = StubClient()
    make_forwarder(hass, entry, client, min_interval=10, power_interval=2)

    for value in ["1", "2", "3", "4"]:
        hass.states.async_set("sensor.house_power", value, attributes)
        freezer.tick(timedelta(seconds=1))
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert _values_of(client, "sensor.house_power") == ["1.0"]


async def test_a_minimum_interval_shorter_than_the_power_interval_is_kept_for_power_sensors(
    hass: HomeAssistant, entry, make_forwarder, freezer
) -> None:
    """The option never makes anything slower."""
    client = StubClient()
    make_forwarder(hass, entry, client, min_interval=1, power_interval=2)

    for watts in ["1500", "4500", "4510"]:
        hass.states.async_set("sensor.house_power", watts, POWER_ATTRIBUTES)
        freezer.tick(timedelta(seconds=1))
    await hass.async_block_till_done()
    await _tick(hass, 2)

    assert _values_of(client, "sensor.house_power") == ["1500.0", "4500.0", "4510.0"]


def test_kilowatts_count_as_power_too() -> None:
    from custom_components.tag_historian.selection import is_power_sensor

    assert is_power_sensor({"device_class": "power", "unit_of_measurement": "kW"})
    assert is_power_sensor({"device_class": "power", "unit_of_measurement": "W"})
    assert not is_power_sensor({"device_class": "power", "unit_of_measurement": "BTU/h"})
    assert not is_power_sensor({"device_class": "power"})
    assert not is_power_sensor(None)
