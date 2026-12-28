"""The cards of a door that is closed for one reason, when it was closed for another before or after."""

from __future__ import annotations

import dataclasses
from datetime import timedelta
from unittest.mock import patch

import pytest
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import issue_registry as ir
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import async_fire_time_changed

from custom_components.tag_historian import repairs
from custom_components.tag_historian.api import (
    TagHistorianAllowanceError,
    TagHistorianAnsweredError,
    TagHistorianConnectionError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import (
    DOMAIN,
    ISSUE_DAILY_QUOTA,
    ISSUE_SERVICE_UNAVAILABLE,
    ISSUE_WRITE_FORBIDDEN,
)
from custom_components.tag_historian.loss import Mark
from custom_components.tag_historian.repairs import issue_id

from .conftest import make_client
from .test_forwarder import StubClient, _advance, entry, make_forwarder  # noqa: F401
from .test_init import CLIENT_PATH, make_entry

BUSY = WriteResult(WriteOutcome.UNAVAILABLE, retry_after=40, message="busy")
NO = WriteResult(WriteOutcome.FORBIDDEN, message="Confirm your email address")


def spent(hours: float) -> WriteResult:
    return WriteResult(
        WriteOutcome.DAILY_QUOTA, retry_after=int(hours * 3600), message="daily measurement quota exceeded"
    )


def card(hass: HomeAssistant, entry, kind: str) -> ir.IssueEntry | None:  # noqa: F811
    issue = ir.async_get(hass).async_get_issue(DOMAIN, issue_id(entry, kind))
    return issue if issue is not None and issue.active else None


async def _reading(hass: HomeAssistant, value: float) -> None:
    hass.states.async_set("sensor.house_power", str(value))
    await hass.async_block_till_done()


@pytest.mark.parametrize("other", [spent(4), NO], ids=["the allowance", "the account"])
async def test_refused_for_what_the_account_has_is_no_time_that_it_was_busy(
    hass: HomeAssistant, entry, make_forwarder, freezer, other: WriteResult  # noqa: F811
) -> None:
    """One 503, four hours of something else, one 503. The card said that it had been busy for 240 minutes."""
    freezer.move_to("2026-12-28 19:59:00+00:00")
    client = StubClient(BUSY, other, BUSY)
    make_forwarder(hass, entry, client)
    await _reading(hass, 1)
    await _advance(hass, freezer, 5)
    await _advance(hass, freezer, 41)
    assert len(client.bodies) == 2
    await _advance(hass, freezer, 4 * 3600 + 1)
    await _reading(hass, 2)
    await _advance(hass, freezer, 5)
    assert len(client.bodies) == 3
    assert card(hass, entry, ISSUE_SERVICE_UNAVAILABLE) is None


async def test_hours_without_a_connection_are_no_time_that_it_was_busy(
    hass: HomeAssistant, entry, make_forwarder, freezer  # noqa: F811
) -> None:
    """The router is off from one to five, with a 503 before and after it. The card said 240 minutes."""
    away = [TagHistorianConnectionError("no route")] * 350
    client = StubClient(BUSY, *away, BUSY)
    make_forwarder(hass, entry, client)
    await _reading(hass, 1)
    await _advance(hass, freezer, 5)
    began = dt_util.utcnow()
    while len(client.bodies) < 352:
        await _advance(hass, freezer, 41)
    assert dt_util.utcnow() - began > timedelta(hours=3)
    assert card(hass, entry, ISSUE_SERVICE_UNAVAILABLE) is None


async def test_busy_and_out_of_reach_by_turns_is_one_time_of_it(
    hass: HomeAssistant, entry, make_forwarder, freezer  # noqa: F811
) -> None:
    client = StubClient(*[BUSY, TagHistorianConnectionError("no route")] * 50)
    make_forwarder(hass, entry, client)
    await _reading(hass, 1)
    await _advance(hass, freezer, 5)
    for _ in range(55):
        await _advance(hass, freezer, 41)
    raised = card(hass, entry, ISSUE_SERVICE_UNAVAILABLE)
    assert raised is not None and 30 <= int(raised.translation_placeholders["minutes"]) <= 38


async def test_busy_with_long_waits_in_between_is_one_time_of_it(
    hass: HomeAssistant, entry, make_forwarder, freezer  # noqa: F811
) -> None:
    long = WriteResult(WriteOutcome.UNAVAILABLE, retry_after=1200, message="busy")
    client = StubClient(*[long] * 6)
    make_forwarder(hass, entry, client)
    await _reading(hass, 1)
    await _advance(hass, freezer, 5)
    for _ in range(3):
        await _advance(hass, freezer, 1201)
    raised = card(hass, entry, ISSUE_SERVICE_UNAVAILABLE)
    assert raised is not None and raised.translation_placeholders["minutes"] == "60"


async def test_a_card_of_hours_ago_goes_when_it_is_busy_anew(
    hass: HomeAssistant, entry, make_forwarder, freezer  # noqa: F811
) -> None:
    """Busy for 40 minutes, out of reach for three hours, and busy again: for a minute now."""
    away = [TagHistorianConnectionError("no route")] * 270
    client = StubClient(*[BUSY] * 60, *away, *[BUSY] * 50)
    make_forwarder(hass, entry, client)
    await _reading(hass, 1)
    await _advance(hass, freezer, 5)
    while len(client.bodies) < 60:
        await _advance(hass, freezer, 41)
    assert card(hass, entry, ISSUE_SERVICE_UNAVAILABLE) is not None
    while len(client.bodies) < 332:
        await _advance(hass, freezer, 41)
    assert card(hass, entry, ISSUE_SERVICE_UNAVAILABLE) is None
    for _ in range(46):
        await _advance(hass, freezer, 41)
    raised = card(hass, entry, ISSUE_SERVICE_UNAVAILABLE)
    assert raised is not None and int(raised.translation_placeholders["minutes"]) < 40


async def test_the_card_of_a_busy_one_goes_when_it_says_that_the_allowance_is_spent(
    hass: HomeAssistant, entry, make_forwarder, freezer  # noqa: F811
) -> None:
    """It says that nothing about the account has changed, and stood beside the other until midnight."""
    freezer.move_to("2026-12-28 13:20:00+00:00")
    client = StubClient(*[BUSY] * 61, spent(10))
    make_forwarder(hass, entry, client)
    await _reading(hass, 1)
    await _advance(hass, freezer, 5)
    for _ in range(60):
        await _advance(hass, freezer, 41)
    assert card(hass, entry, ISSUE_SERVICE_UNAVAILABLE) is not None
    await _advance(hass, freezer, 41)
    assert len(client.bodies) == 62
    assert card(hass, entry, ISSUE_DAILY_QUOTA) is not None
    assert card(hass, entry, ISSUE_SERVICE_UNAVAILABLE) is None


async def test_a_card_that_is_ignored_is_not_brought_back_by_a_reload(hass: HomeAssistant) -> None:
    """To save the options, as the card says to do, is a reload."""
    mine = make_entry(hass, ["sensor.house_power"])
    client = make_client()
    client.async_write.return_value = spent(10)
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(mine.entry_id)
        await hass.async_block_till_done()
        await _reading(hass, 1)
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=5))
        await hass.async_block_till_done()
        ir.async_ignore_issue(hass, DOMAIN, issue_id(mine, ISSUE_DAILY_QUOTA), True)
        asked = client.async_write.await_count
        await hass.config_entries.async_reload(mine.entry_id)
        await hass.async_block_till_done()
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=5))
        await hass.async_block_till_done(wait_background_tasks=True)
        assert client.async_write.await_count > asked, "and it is refused again"
        again = card(hass, mine, ISSUE_DAILY_QUOTA)
        assert await hass.config_entries.async_unload(mine.entry_id)
        await hass.async_block_till_done()
    assert again is not None
    assert again.dismissed_version is not None


async def test_a_card_that_is_ignored_is_not_brought_back_by_a_restart_into_an_outage(
    hass: HomeAssistant, entry, make_forwarder, freezer  # noqa: F811
) -> None:
    """Over a restart Home Assistant keeps an issue that is not active, for what was ignored."""
    repairs.async_raise_daily_quota_issue(hass, entry, 3600)
    ir.async_ignore_issue(hass, DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA), True)
    registry, key = ir.async_get(hass), (DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA))
    registry.issues[key] = dataclasses.replace(registry.issues[key], active=False)
    client = StubClient(TagHistorianConnectionError("no route"), spent(10))
    make_forwarder(hass, entry, client)
    await _reading(hass, 1)
    await _advance(hass, freezer, 5)
    await _advance(hass, freezer, 31)
    assert len(client.bodies) == 2
    again = card(hass, entry, ISSUE_DAILY_QUOTA)
    assert again is not None
    assert again.dismissed_version is not None


async def test_the_card_goes_at_its_time_also_where_no_wait_ends(
    hass: HomeAssistant, entry, make_forwarder, freezer  # noqa: F811
) -> None:
    """A mark waits for the allowance a quarter of an hour. Then the account may not write at all, for days."""
    freezer.move_to("2026-12-28 23:30:00+00:00")

    class Closed(StubClient):
        async def async_mark_lost(self, readings):
            if dt_util.utcnow().minute == 30:
                raise TagHistorianAllowanceError("answered 402: Daily measurement quota exceeded")
            raise TagHistorianAnsweredError("answered 403")

    forwarder = make_forwarder(hass, entry, Closed(*[NO] * 100))
    forwarder.mark_lost(Mark("sensor.outdoor_temperature", int(dt_util.utcnow().timestamp()), 1.0))
    await _advance(hass, freezer, 1)
    assert card(hass, entry, ISSUE_DAILY_QUOTA) is not None
    for value in range(8):
        await _reading(hass, value)
        await _advance(hass, freezer, 5)
        await _advance(hass, freezer, 295)
    assert dt_util.utcnow().day == 29
    assert card(hass, entry, ISSUE_WRITE_FORBIDDEN) is not None
    assert card(hass, entry, ISSUE_DAILY_QUOTA) is None


async def test_a_refusal_that_names_no_wait_is_one_until_midnight_on_the_card(
    hass: HomeAssistant, entry, make_forwarder, freezer  # noqa: F811
) -> None:
    """Behind something that leaves Retry-After out. The card said "now", and came and went twice a minute."""
    await hass.config.async_set_time_zone("Europe/Stockholm")
    freezer.move_to("2026-12-28 20:00:00+00:00")
    log: list[str] = []

    @callback
    def changed(event) -> None:
        log.append(event.data["action"])

    hass.bus.async_listen(ir.EVENT_REPAIRS_ISSUE_REGISTRY_UPDATED, changed)
    client = StubClient(*[spent(0)] * 6)
    make_forwarder(hass, entry, client)
    await _reading(hass, 1)
    await _advance(hass, freezer, 5)
    for _ in range(4):
        await _advance(hass, freezer, 31)
    assert len(client.bodies) == 5
    assert "remove" not in log
    assert card(hass, entry, ISSUE_DAILY_QUOTA).translation_placeholders == {"time": "01:00"}
