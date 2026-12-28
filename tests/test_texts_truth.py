"""Sentences of the README and of the setup, held against what is sent.

Each test has a sentence as somebody reads it, and holds what is sent against it.
"""

# ruff: noqa: F811
from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.helpers import issue_registry as ir
from pytest_homeassistant_custom_component.common import async_capture_events

from custom_components.tag_historian import forwarder as forwarder_module
from custom_components.tag_historian import repairs
from custom_components.tag_historian.api import (
    TagHistorianAllowanceError,
    TagHistorianConnectionError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import DOMAIN, ISSUE_DAILY_QUOTA, MAX_QUEUE_LENGTH

from .conftest import STUB_QUOTA, make_client
from .test_init import CLIENT_PATH, make_entry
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
    "de": "Ältere werden verworfen und gehen in der Regel verloren",
    "en": "Older ones are dropped and, as a rule, lost",
    "es": "Las anteriores se descartan y, por lo general, se pierden",
    "fr": "Les mesures plus anciennes sont abandonnées et, en règle générale, perdues",
    "pt": "As anteriores são descartadas e, em geral, se perdem",
    "pt-BR": "As anteriores são descartadas e, em geral, se perdem",
    "sv": "Äldre kastas och går i regel förlorade",
}


@pytest.mark.parametrize("restart", [False, True])
async def test_what_is_dropped_while_the_allowance_is_spent_may_be_lost(
    hass: HomeAssistant, started, recorder, freezer, monkeypatch, restart: bool
) -> None:
    """ "Older ones are dropped and, as a rule, lost": the card of a spent allowance.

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


TEN_THOUSAND = {
    "de": "Die neuesten zehntausend Messwerte",
    "en": "The newest ten thousand readings",
    "es": "Las diez mil mediciones más recientes",
    "fr": "Les dix mille mesures les plus récentes",
    "pt": "As dez mil leituras mais recentes",
    "pt-BR": "As dez mil leituras mais recentes",
    "sv": "De senaste tio tusen mätvärdena",
}


def test_the_card_of_a_spent_allowance_names_what_there_is() -> None:
    """How many readings are held, and the box to change by the name it has on the screen."""
    assert MAX_QUEUE_LENGTH == 10_000, "the card says ten thousand, in words"
    texts = Path(repairs.__file__).parent / "translations"
    assert {path.stem for path in texts.glob("*.json")} == set(TEN_THOUSAND)
    for language, words in TEN_THOUSAND.items():
        said = json.loads((texts / f"{language}.json").read_text(encoding="utf-8"))
        card = said["issues"]["daily_quota_exceeded"]["description"]
        assert words in card, language
        assert said["options"]["step"]["select"]["data"]["min_interval"] in card, language


@pytest.mark.parametrize("reloaded", [False, True])
@pytest.mark.parametrize("answer", ["none", "busy", "partly"])
async def test_the_card_of_a_spent_allowance_does_not_outlive_the_time_it_names(
    hass: HomeAssistant, freezer, answer: str, reloaded: bool
) -> None:
    """ "until the limit resets at {time}": after that it is not so, whatever the next write meets."""
    freezer.move_to(datetime(2026, 12, 28, 23, 0, tzinfo=UTC))
    limit = STUB_QUOTA.measurements_per_day_limit
    client = make_client(quota=dataclasses.replace(STUB_QUOTA, measurements_today=limit))
    client.async_write.return_value = WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=3570)
    entry = make_entry(hass, [POWER], min_interval=0)
    issues, card = ir.async_get(hass), (DOMAIN, repairs.issue_id(entry, ISSUE_DAILY_QUOTA))
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        hass.states.async_set(POWER, "10")
        await wait(hass, freezer, 3480)
        assert issues.async_get_issue(*card) is not None
        if answer == "none":
            client.async_write.side_effect = TagHistorianConnectionError("no route to host")
            client.async_get_quota.side_effect = TagHistorianConnectionError("no route to host")
        else:
            client.async_write.return_value = {
                "busy": WriteResult(WriteOutcome.BACK_PRESSURE, retry_after=30),
                "partly": WriteResult(
                    WriteOutcome.PARTIAL_TAG_QUOTA, skipped_tags=["one"], dropped_points=1
                ),
            }[answer]
        if reloaded:
            assert await hass.config_entries.async_reload(entry.entry_id)
        await wait(hass, freezer, 180)
        assert issues.async_get_issue(*card) is None
        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_with_a_larger_allowance_a_reload_sends_at_once(hass: HomeAssistant, freezer) -> None:
    """ "or at once if you reload the integration": the README's table of what can go wrong.

    What is left to somebody who has switched off polling for it, too: then nobody looks at the plan.
    """
    freezer.move_to(T0)
    limit = STUB_QUOTA.measurements_per_day_limit
    client = make_client(quota=dataclasses.replace(STUB_QUOTA, measurements_today=limit))
    client.async_write.return_value = WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=36000)
    entry = make_entry(hass, [POWER], min_interval=0)
    hass.config_entries.async_update_entry(entry, pref_disable_polling=True)
    issues, card = ir.async_get(hass), (DOMAIN, repairs.issue_id(entry, ISSUE_DAILY_QUOTA))
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        hass.states.async_set(POWER, "10")
        await wait(hass, freezer, 30)
        client.async_get_quota.return_value = dataclasses.replace(
            STUB_QUOTA, measurements_today=limit, measurements_per_day_limit=2 * limit
        )
        client.async_write.return_value = WriteResult(WriteOutcome.OK)
        await wait(hass, freezer, 3600)
        assert client.async_write.await_count == 1
        assert issues.async_get_issue(*card) is not None

        assert await hass.config_entries.async_reload(entry.entry_id)
        await wait(hass, freezer, 10)
        written = [call.args[0] for call in client.async_write.await_args_list]
        assert written[0] in "\n".join(written[1:]), "the reading that was held"
        assert issues.async_get_issue(*card) is None
        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


STARTS_AGAIN = {
    "de": "innerhalb von etwa einer Viertelstunde wieder gesendet",
    "en": "sending starts again within about a quarter of an hour",
    "es": "se vuelven a enviar en un cuarto de hora, más o menos",
    "fr": "l\u2019envoi reprend au bout d\u2019un quart d\u2019heure environ",
    "pt": "o envio recomeça em cerca de quinze minutos",
    "pt-BR": "o envio recomeça em cerca de quinze minutos",
    "sv": "börjar mätvärdena skickas igen inom ungefär en kvart",
}


async def test_with_a_larger_allowance_sending_starts_again_within_a_quarter_of_an_hour(
    hass: HomeAssistant, freezer
) -> None:
    """ "With a larger allowance, sending starts again within about a quarter of an hour": the card.

    Until 2026.17.0 it waited until midnight, and until 2026.18.0b1 the card said to
    reload the integration. The entry as it is set up, with its own look at the plan.
    """
    freezer.move_to(T0)
    limit = STUB_QUOTA.measurements_per_day_limit
    client = make_client(quota=dataclasses.replace(STUB_QUOTA, measurements_today=limit))
    refused = WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=36000, message="spent")
    client.async_write.return_value = refused
    entry = make_entry(hass, [POWER], min_interval=0)
    issues, card = ir.async_get(hass), (DOMAIN, repairs.issue_id(entry, ISSUE_DAILY_QUOTA))
    with patch(CLIENT_PATH, return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        hass.states.async_set(POWER, "10")
        await wait(hass, freezer, 30)
        assert client.async_write.await_count == 1
        await wait(hass, freezer, 3 * 3600)
        assert client.async_write.await_count == 1, "it does not hammer a closed door"
        assert client.async_get_quota.await_count >= 12, "but looks every quarter of an hour"
        assert issues.async_get_issue(*card) is not None

        # A larger plan. Should it be refused all the same, it waits for the next look.
        client.async_get_quota.return_value = dataclasses.replace(
            STUB_QUOTA, measurements_today=limit, measurements_per_day_limit=limit + 1000
        )
        await wait(hass, freezer, 15 * 60 + 30)
        assert client.async_write.await_count == 2
        assert issues.async_get_issue(*card) is not None

        # The next look shows the very same numbers.
        client.async_write.return_value = WriteResult(WriteOutcome.OK)
        await wait(hass, freezer, 15 * 60 + 30)
        assert client.async_write.await_count == 3
        assert client.async_write.await_args.args == client.async_write.await_args_list[0].args
        assert issues.async_get_issue(*card) is None

        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()

    texts = Path(repairs.__file__).parent / "translations"
    assert {path.stem for path in texts.glob("*.json")} == set(STARTS_AGAIN)
    for language, words in STARTS_AGAIN.items():
        said = json.loads((texts / f"{language}.json").read_text(encoding="utf-8"))
        assert words in said["issues"]["daily_quota_exceeded"]["description"], language


async def test_a_mark_that_waits_for_the_allowance_goes_as_soon_as_there_is_room(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """A mark goes in front of the readings, and waits for the allowance as they do.

    Meanwhile it is tried every quarter of an hour. The card stands there all that
    time: taken away and put back, it would come back to who has chosen to ignore it.
    """
    freezer.move_to(T0)
    account.line = {DOOR}
    stood(hass, DOOR, "off", timedelta(minutes=5))
    entry = await chosen(DOOR)
    await wait(hass, freezer, 60)
    tried: list[int] = []

    async def no_room(_readings) -> None:
        tried.append(1)
        if account.spent:
            raise TagHistorianAllowanceError("spent")

    account.before_a_mark = no_room
    account.spent = True
    lost = await lose(hass, DOOR)
    await wait(hass, freezer, 320)
    issues, card = ir.async_get(hass), (DOMAIN, repairs.issue_id(entry, ISSUE_DAILY_QUOTA))
    assert issues.async_get_issue(*card) is not None
    changes = async_capture_events(hass, ir.EVENT_REPAIRS_ISSUE_REGISTRY_UPDATED)
    await wait(hass, freezer, 2000)
    assert len(tried) >= 3
    assert account.marks == []
    assert issues.async_get_issue(*card) is not None
    assert [change.data for change in changes if change.data["action"] == "remove"] == []

    account.spent = False
    entry.runtime_data.forwarder.async_quota_read(STUB_QUOTA)
    await wait(hass, freezer, 5)
    assert [at for _, _, at in account.marks] == [lost]
    assert issues.async_get_issue(*card) is None
