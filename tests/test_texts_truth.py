"""Sentences of the README and of the setup, held against what is sent.

Each test has a sentence as somebody reads it, and holds what is sent against it.
"""

# ruff: noqa: F811
from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path

import pytest
from homeassistant.core import HomeAssistant

from custom_components.tag_historian import forwarder as forwarder_module
from custom_components.tag_historian import repairs
from custom_components.tag_historian.api import WriteOutcome, WriteResult

from .test_loss import lose, wait
from .test_no_loss import Server, drain, missed, put
from .test_persistence import (  # noqa: F401 - the fixtures are used by name
    DOOR,
    POWER,
    T0,
    entry,
    recorder,
    started,
)
from .test_present_state import (  # noqa: F401 - the fixtures are used by name
    Account,
    account,
    chosen,
    pass_time,
    stood,
)

PLUG = "switch.kitchen_plug"


async def test_one_just_chosen_has_the_time_home_assistant_last_updated_it(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """ "sends the state it is in at once, with the time Home Assistant last updated it": README.

    A door that has been shut for three days, and whose device said a minute ago
    how much there is left in its battery: an attribute of the same entity.
    """
    freezer.move_to(T0)
    stood(hass, DOOR, "off", timedelta(days=3), battery=81)
    updated = (hass.states.get(DOOR).last_updated + timedelta(days=3, minutes=-1)).timestamp()
    hass.states.async_set(DOOR, "off", {"battery": 80}, timestamp=updated)
    since = hass.states.get(DOOR).last_changed
    assert (T0 - since).days == 3, "it has been shut since then"

    await chosen(DOOR)
    await pass_time(hass, freezer, 3)

    assert account.readings == [(DOOR, 0.0, int(updated))]


async def test_one_that_was_sent_before_sends_what_the_recorder_has_of_it_since(
    hass: HomeAssistant, started, recorder, freezer
) -> None:
    """ "One that was sent before sends what Home Assistant's recorder has of it since then": Configure."""
    freezer.move_to(T0)
    server = Server()
    first = await started(server, entities=[POWER, DOOR])
    await put(hass, recorder, freezer, POWER, 1)
    await drain(hass, freezer, 2)
    await first.async_shutdown()

    without = await started(server, entities=[DOOR])
    for value in range(2, 42):
        missed(hass, recorder, freezer, POWER, value)
    await drain(hass, freezer, 2)
    await without.async_shutdown()
    assert server.values() == [1.0]

    await started(server, entities=[POWER, DOOR])
    await drain(hass, freezer, 5)
    assert server.values()[1:] == [float(value) for value in range(2, 42)]


async def test_a_mark_is_one_reading_for_each_entity_each_time_it_is_lost(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """ "A mark is one reading of your daily allowance, for each entity and each time it is lost": README.

    One device with three entities the line goes by, lost twice.
    """
    freezer.move_to(T0)
    device = ["binary_sensor.press_running", "sensor.press_speed", "sensor.press_product"]
    account.line = set(device)
    for entity_id in device:
        stood(hass, entity_id, 1 if entity_id.startswith("sensor") else "on", timedelta(hours=1))
    await chosen(*device)
    await wait(hass, freezer, 60)
    for entity_id in device:
        await lose(hass, entity_id)
    await wait(hass, freezer, 320)
    assert sorted(tag for tag, _, _ in account.marks) == sorted(device)
    for entity_id in device:
        hass.states.async_set(entity_id, "1" if entity_id.startswith("sensor") else "on")
    await wait(hass, freezer, 60)
    for entity_id in device:
        await lose(hass, entity_id)
    await wait(hass, freezer, 320)
    assert sorted(tag for tag, _, _ in account.marks) == sorted(device * 2)


async def test_no_reading_while_nothing_changes(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """ "sends what changes, and no reading while nothing changes, a production line that stands still included" """
    freezer.move_to(T0)
    account.line = {DOOR}
    stood(hass, DOOR, "off", timedelta(hours=1))
    await chosen(DOOR)
    await wait(hass, freezer, 60)
    assert len(account.stored) == 1
    account.signs.clear()
    await wait(hass, freezer, 3600)
    assert len(account.stored) == 1
    assert 58 <= len(account.signs) <= 61, "once a minute"


async def test_without_a_line_it_is_asked_every_quarter_of_an_hour(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """ "Without one ... Tag Historian is only asked, every quarter of an hour, whether there is one" """
    freezer.move_to(T0)
    stood(hass, DOOR, "off", timedelta(hours=1))
    await chosen(DOOR)
    await wait(hass, freezer, 60)
    account.signs.clear()
    await wait(hass, freezer, 4 * 3600)
    assert 15 <= len(account.signs) <= 17
    assert len(account.stored) == 1

    # "It begins within about a quarter of an hour after you have built your first line."
    account.line = {DOOR}
    account.signs.clear()
    await wait(hass, freezer, 960)
    assert len(account.signs) >= 1


async def test_nothing_is_kept_back_by_the_minimum_interval_when_it_is_back(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """ "When the entity is back its state is sent at once, also when that is the one from before" - an hour's interval."""
    freezer.move_to(T0)
    account.line = {DOOR}
    stood(hass, DOOR, "off", timedelta(minutes=1))
    await chosen(DOOR, min_interval=3600)
    await wait(hass, freezer, 60)
    lost = await lose(hass, DOOR)
    await wait(hass, freezer, 310)
    assert [at for _, _, at in account.marks] == [lost]
    hass.states.async_set(DOOR, "off")
    back = int(hass.states.get(DOOR).last_updated.timestamp())
    await wait(hass, freezer, 20)
    assert account.readings[-1] == (DOOR, 0.0, back)


async def test_a_changed_attribute_sends_the_same_state_once_more(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """ "A changed attribute is a change as well: the same state is sent once more": README."""
    freezer.move_to(T0)
    stood(hass, PLUG, "on", timedelta(hours=1), power=1)
    await chosen(PLUG)
    await wait(hass, freezer, 60)
    begin = len(account.stored)
    for power in range(2, 14):
        hass.states.async_set(PLUG, "on", {"power": power})
        await wait(hass, freezer, 10)
    await wait(hass, freezer, 10)
    assert account.readings[begin:] == [(PLUG, 1.0, at) for _, _, at in account.readings[begin:]]
    assert len(account.stored) - begin == 12


class Spent(Server):
    """A Tag Historian that refuses readings for an hour while the day's allowance is spent."""

    spent = False

    async def async_write(self, body: str) -> WriteResult:
        if self.spent:
            return WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=3600)
        return await super().async_write(body)


MAY_BE_LOST = {
    "de": "werden die ältesten verworfen und können verloren gehen",
    "en": "the oldest are dropped and may be lost",
    "es": "las más antiguas se descartan y pueden perderse",
    "fr": "les plus anciennes sont abandonnées et peuvent être perdues",
    "pt": "as mais antigas são descartadas e podem se perder",
    "pt-BR": "as mais antigas são descartadas e podem se perder",
    "sv": "kastas de äldsta och kan gå förlorade",
}


@pytest.mark.parametrize("restart", [False, True])
async def test_what_is_dropped_while_the_allowance_is_spent_may_be_lost(
    hass: HomeAssistant, started, recorder, freezer, monkeypatch, restart: bool
) -> None:
    """ "the oldest are dropped and may be lost": the card of a spent allowance.

    Until 2026.17.0 it said that they were read back from the recorder and arrived
    after all. None are, and after a restart meanwhile some.
    """
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 5)
    freezer.move_to(T0)
    server = Spent()
    forwarder = await started(server)
    await put(hass, recorder, freezer, POWER, 10)
    await drain(hass, freezer, 3)
    server.spent = True
    for value in range(11, 14):
        await put(hass, recorder, freezer, POWER, value)
    if restart:
        await forwarder.async_shutdown()
        missed(hass, recorder, freezer, POWER, 14)
        await started(server)
        await drain(hass, freezer, 1)
    else:
        await put(hass, recorder, freezer, POWER, 14)
    for value in range(15, 21):
        await put(hass, recorder, freezer, POWER, value)
    server.spent = False
    freezer.tick(timedelta(hours=1))
    await drain(hass, freezer, 20)

    held = [16, 17, 18, 19, 20]
    missed_and_dropped = [14, 15] if restart else []
    assert server.values() == [10, *missed_and_dropped, *held], "and the recorder has them all"

    texts = Path(repairs.__file__).parent / "translations"
    assert {path.stem for path in texts.glob("*.json")} == set(MAY_BE_LOST)
    for language, words in MAY_BE_LOST.items():
        said = json.loads((texts / f"{language}.json").read_text(encoding="utf-8"))
        assert words in said["issues"]["daily_quota_exceeded"]["description"], language


async def test_a_larger_allowance_is_used_once_the_integration_is_loaded_again(
    hass: HomeAssistant, started, recorder, freezer
) -> None:
    """ "or move to a plan with a larger allowance, and then reload this integration" """
    freezer.move_to(T0)
    server = Spent()
    forwarder = await started(server)
    await put(hass, recorder, freezer, POWER, 10)
    await drain(hass, freezer, 3)
    server.spent = True
    await put(hass, recorder, freezer, POWER, 11)
    await drain(hass, freezer, 3)
    server.spent = False
    await drain(hass, freezer, 20)
    assert server.values() == [10], "it waits as long as it was told to"
    await forwarder.async_shutdown()
    await started(server)
    await drain(hass, freezer, 3)
    await put(hass, recorder, freezer, POWER, 12)
    await drain(hass, freezer, 3)
    assert server.values() == [10, 11, 12]
