"""A device replaced, answered "Yes": what nobody had sent by then, on either side of the swap.

tests/test_replaced_no_loss.py is what the forwarder HELD of the old entity
when the card was answered. This is what it did not hold:

* THE STRETCH IN BETWEEN. From the old entity going away to the answer - hours,
  or months for a card that was ignored - the new entity measured and was not
  selected. Nothing of it was sent, and the history import refuses it for
  good: it is newer than the first live reading of the history it has just
  become part of. It is in Home Assistant's recorder, and is read back from
  there, as late live data, like any gap.
* A RESTART BEFORE THE ANSWER. What the old entity recorded and this
  integration had not sent was neither read nor counted once a start had found
  the entity gone.
* AN ENTRY THAT IS NOT RUNNING when the card is answered: the answer was half
  done, and what was saved of the old entity went out under the old name.
* A COUNT THAT WAS NOT TRUE: "a gap not read back" whenever a catch-up pass
  was waiting for any reason at all.

The stand-in Tag Historian is the one of tests/test_replaced_no_loss.py: it
keeps what it takes under the tag it belongs to, former names included.
"""

# ruff: noqa: F811
from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.helpers import entity_registry as er
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import async_get_stats
from custom_components.tag_historian.api import LineageOutcome, LineageResult
from custom_components.tag_historian.const import (
    CONF_ENTITIES,
    CONF_MIN_INTERVAL,
    ISSUE_ENTITY_REPLACED,
    REPLACEMENT_ENTRY_WAIT_SECONDS,
)
from custom_components.tag_historian.line_protocol import encode_point

from .conftest import TRANSLATIONS_DIR
from .test_persistence import FakeRecorder, recorder  # noqa: F401 - the fixture is used by name
from .test_replaced_no_loss import (
    NEW_TAG,
    OLD_TAG,
    TagHistorian,
    answer_yes,
    loaded,  # noqa: F401 - the fixture is used by name
    nothing_dropped,
    report,
    wait,
)
from .test_replacements import (
    ENGLISH,
    LANGUAGES,
    card,
    fix_flow,
    make_entry,
    register,
    remove,
    render,
    watch,
)

REPLACEMENTS = "custom_components.tag_historian.replacements"


class Server(TagHistorian):
    """The stand-in, which can also be unable to say what it has."""

    def __init__(self) -> None:
        super().__init__()
        self.cannot_say = False
        self.asked = 0

    async def async_get_newest_readings(self) -> dict[str, float | None]:
        self.asked += 1
        if self.cannot_say:
            raise RuntimeError("not a list")
        return await super().async_get_newest_readings()


@pytest.fixture
def server() -> Server:
    return Server()


def stamp_of(server: TagHistorian, value: float) -> list[float]:
    """The time each stored line with this value carries, in epoch seconds."""
    return [
        float(line.rsplit(" ", 1)[1])
        for _, _, line in server.stored
        if float(line.split(" ")[1].split(",")[0].removeprefix("value=")) == value
    ]


async def an_old_meter_that_went(
    hass: HomeAssistant, loaded, freezer, recorder: FakeRecorder, **options
) -> tuple[MockConfigEntry, str]:
    """An old meter the entry sends, its 101 delivered, removed, and found gone by the next look."""
    old = register(hass, "old_meter")
    entry = make_entry(hass, [old])
    if options:
        hass.config_entries.async_update_entry(entry, options={**entry.options, **options})
    await loaded(entry)
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    recorder.record(old, "101", dt_util.utcnow())
    await wait(hass, freezer, 2)

    remove(hass, old)
    await wait(hass, freezer, 60)
    assert await watch(hass, entry).async_scan() == [], "gone, and no successor yet"
    return entry, old


async def measured(
    hass: HomeAssistant, freezer, recorder: FakeRecorder, entity_id: str, value, seconds: float = 600
) -> float:
    """A reading of an entity nobody sends yet: its state changes, and the recorder keeps it."""
    await wait(hass, freezer, seconds)
    hass.states.async_set(entity_id, str(value))
    await hass.async_block_till_done()
    recorder.record(entity_id, str(value), dt_util.utcnow())
    return dt_util.utcnow().timestamp()


async def a_new_meter(hass: HomeAssistant, freezer, recorder: FakeRecorder, first: int = 3) -> str:
    """The new meter, fitted an hour after the old one went, reporting from then on."""
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value=str(first))
    recorder.record(new, str(first), dt_util.utcnow())
    return new


# --------------------------------------------------------------------------
# 1. The stretch between the old entity going and the answer
# --------------------------------------------------------------------------


async def test_what_the_new_entity_measured_before_the_answer_is_read_back_and_sent_oldest_first(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """Hours of the new meter, with the card unanswered: in the one history, once, at their own times."""
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = await a_new_meter(hass, freezer, recorder)
    at = {value: await measured(hass, freezer, recorder, new, value) for value in (4, 5)}
    await wait(hass, freezer, 600)

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)

    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 4.0, 5.0], "the stretch, oldest first"
    assert stamp_of(server, 4.0) == [pytest.approx(at[4], abs=1)], "with the time it was measured"
    assert stamp_of(server, 5.0) == [pytest.approx(at[5], abs=1)]
    stats = async_get_stats(hass, entry.entry_id)
    assert stats.backfilled == 3, "and counted as read back from the recorder"

    # The live readings carry on behind it, and nothing is sent twice.
    await report(hass, freezer, new, 6)
    recorder.record(new, "6", dt_util.utcnow())
    await wait(hass, freezer, 2)
    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 4.0, 5.0, 6.0]
    assert server.tags == {NEW_TAG}
    nothing_dropped(hass, entry)


async def test_the_stretch_is_thinned_by_the_minimum_interval_as_live_readings_are(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """Ten seconds apart with a ten-minute interval: the first, and the one each burst ended on."""
    entry, old = await an_old_meter_that_went(
        hass, loaded, freezer, recorder, **{CONF_MIN_INTERVAL: 600}
    )
    new = await a_new_meter(hass, freezer, recorder)
    for value in (4, 5):
        await measured(hass, freezer, recorder, new, value, seconds=10)
    await measured(hass, freezer, recorder, new, 6, seconds=900)
    await wait(hass, freezer, 3600)

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)

    # 3 goes; 4 is held and replaced by 5, which goes when the interval is up;
    # 6 comes inside the next interval and goes when that one is up.
    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 5.0, 6.0]
    nothing_dropped(hass, entry)


async def test_the_stretch_waits_for_the_days_allowance_and_survives_a_reload_meanwhile(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """It is live data arriving late: refused while the allowance is spent, and not forgotten."""
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = await a_new_meter(hass, freezer, recorder)
    await measured(hass, freezer, recorder, new, 4)
    await wait(hass, freezer, 600)

    server.spent = True
    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)
    assert server.values(NEW_TAG) == [100.0, 101.0], "read back, and not taken"
    assert entry.runtime_data.forwarder.stats.queued == 2

    # Another option changed, a restart: what was read back is not saved,
    # because the recorder still has it - and where to read from is.
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    await wait(hass, freezer, 5)
    assert server.values(NEW_TAG) == [100.0, 101.0]

    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 5)
    await wait(hass, freezer, 2)
    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 4.0, 5.0], "each once"
    nothing_dropped(hass, entry)


async def test_what_is_held_of_the_old_entity_goes_before_the_stretch_of_the_new_one(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """One history, in the order it happened: the old meter's last reading, then the new one's first."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    recorder.record(old, "101", dt_util.utcnow())
    await wait(hass, freezer, 2)
    server.spent = True
    await report(hass, freezer, old, 102)
    recorder.record(old, "102", dt_util.utcnow())
    await wait(hass, freezer, 2)
    remove(hass, old)
    await wait(hass, freezer, 60)
    await watch(hass, entry).async_scan()
    new = await a_new_meter(hass, freezer, recorder)
    await measured(hass, freezer, recorder, new, 4)

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)
    assert server.values(OLD_TAG) + server.values(NEW_TAG) == [100.0, 101.0], "nothing taken yet"

    server.spent = False
    await wait(hass, freezer, 3601)
    await wait(hass, freezer, 5)
    await report(hass, freezer, new, 5)
    await wait(hass, freezer, 2)

    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 3.0, 4.0, 5.0]
    assert server.tags == {NEW_TAG}
    nothing_dropped(hass, entry)


async def test_the_stretch_is_not_read_from_before_what_tag_historian_already_has_in_the_tag(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """The new entity's tag has readings already: only what is newer than its newest is sent.

    The two are merged then, and the tag holds what something else wrote
    there - the entity itself, selected once before, or another source. The
    live path does not deduplicate, so Tag Historian is asked how new its
    newest reading of the tag is before anything of the stretch is sent.
    """
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = await a_new_meter(hass, freezer, recorder)
    await measured(hass, freezer, recorder, new, 4)
    # Tag Historian has that one, from somewhere else.
    server.stored.append((NEW_TAG, NEW_TAG, encode_point(new, 4.0, dt_util.utcnow())))
    await measured(hass, freezer, recorder, new, 5)
    await wait(hass, freezer, 600)

    asked = server.asked
    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)

    assert server.asked > asked, "asked before anything of the stretch went"
    assert server.values(NEW_TAG) == [100.0, 101.0, 4.0, 5.0], "4 once, and 3 is older than what is there"
    nothing_dropped(hass, entry)


async def test_a_stretch_tag_historian_cannot_say_about_is_counted_and_not_sent(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder, caplog
) -> None:
    """Asked five times what it has, and no usable answer: a doubled history is not risked."""
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = await a_new_meter(hass, freezer, recorder)
    await measured(hass, freezer, recorder, new, 4)
    await wait(hass, freezer, 600)

    server.cannot_say = True
    await answer_yes(hass, entry, old, new)
    for _ in range(6):
        await wait(hass, freezer, 31)
    await report(hass, freezer, new, 5)
    await wait(hass, freezer, 2)

    assert server.values(NEW_TAG) == [100.0, 101.0, 5.0], "the live readings carry on"
    stats = async_get_stats(hass, entry.entry_id)
    assert stats.gaps_not_read == 1, "and the stretch is a gap not read back"
    assert f"could not say how new its newest reading of {new} is" in caplog.text


async def test_a_stretch_older_than_the_recorder_keeps_is_read_as_far_as_it_goes_and_counted(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder, monkeypatch, caplog
) -> None:
    """A card ignored for twelve days, a recorder that keeps ten: the first two are gone, and it says so."""
    monkeypatch.setattr(
        "custom_components.tag_historian.history.recorder_keep_days", lambda hass: 10
    )
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = register(hass, "new_meter", value="3")  # what it measured then is purged by now
    await wait(hass, freezer, 3 * 86400)
    await measured(hass, freezer, recorder, new, 4)
    await wait(hass, freezer, 9 * 86400)
    hass.states.async_set(new, "5")  # it reports still, or there is no pair

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)

    assert server.values(NEW_TAG) == [100.0, 101.0, 4.0, 5.0], "what the recorder still has"
    stats = async_get_stats(hass, entry.entry_id)
    assert stats.gaps_not_read == 1, "and what it has let go of is a gap not read back"
    assert "the recorder keeps 10 days" in caplog.text


async def test_a_stretch_within_what_the_recorder_keeps_counts_nothing(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder, monkeypatch
) -> None:
    monkeypatch.setattr(
        "custom_components.tag_historian.history.recorder_keep_days", lambda hass: 10
    )
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = await a_new_meter(hass, freezer, recorder)
    await wait(hass, freezer, 8 * 86400)
    hass.states.async_set(new, "4")

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)

    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 4.0]
    nothing_dropped(hass, entry)


async def test_a_look_that_found_the_old_entity_gone_late_is_put_right_by_the_recorder(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder, monkeypatch
) -> None:
    """The first look after the removal was the answer's own: the recorder knows when it went."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    recorder.record(old, "101", dt_util.utcnow())
    await wait(hass, freezer, 2)
    remove(hass, old)
    removed = dt_util.utcnow()

    async def _last_recorded(hass: HomeAssistant, entity_id: str):
        return removed if entity_id == old else None

    monkeypatch.setattr(f"{REPLACEMENTS}.async_last_recorded", _last_recorded)
    new = await a_new_meter(hass, freezer, recorder)
    await measured(hass, freezer, recorder, new, 4)
    await wait(hass, freezer, 600)

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)

    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 4.0]
    nothing_dropped(hass, entry)


async def test_a_new_entity_that_is_sent_already_has_nothing_read_back_and_the_card_says_so(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """Selected by hand some time after the old one went: its own watermark is the line."""
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = await a_new_meter(hass, freezer, recorder)
    await measured(hass, freezer, recorder, new, 4)
    hass.config_entries.async_update_entry(
        entry, options={**entry.options, CONF_ENTITIES: [old, new]}
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    await report(hass, freezer, new, 5)
    recorder.record(new, "5", dt_util.utcnow())
    await wait(hass, freezer, 2)
    assert server.values(NEW_TAG) == [4.0, 5.0]

    assert await watch(hass, entry).async_scan() == [(old, new)]
    flow = await fix_flow(hass, card(hass, entry, old, new))
    text = render("en", await flow.async_step_init())
    assert f"{new} is sent from here already, so nothing is read back for it" in text
    assert "is read from Home Assistant's recorder" not in text

    result = await flow.async_step_keep_years()
    await hass.async_block_till_done(wait_background_tasks=True)
    assert result["type"] is FlowResultType.CREATE_ENTRY
    await wait(hass, freezer, 5)
    await report(hass, freezer, new, 6)
    await wait(hass, freezer, 2)

    assert sorted(server.values(NEW_TAG)) == [4.0, 5.0, 6.0, 100.0, 101.0], "3 is not added"
    assert entry.runtime_data.forwarder._joined == {}
    nothing_dropped(hass, entry)


async def test_the_card_says_what_is_read_back_and_what_cannot_be(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = await a_new_meter(hass, freezer, recorder)
    assert await watch(hass, entry).async_scan() == [(old, new)]

    text = render("en", await (await fix_flow(hass, card(hass, entry, old, new))).async_step_init())
    for claim in (
        f"{new} is not sent from here yet",
        f"What it has measured since {old} went away is read from Home Assistant's recorder",
        "oldest first, as far back as the recorder still holds it",
        "count against the day's allowance",
        "What the recorder no longer holds cannot be added afterwards",
        "older than the first reading Tag Historian received live",
        "backfilled_from_recorder counts what was read back",
        "gaps_not_read_back a stretch that began before the days the recorder keeps",
    ):
        assert claim in text, claim
    assert "{" not in text, "a placeholder nothing filled"
    assert "cannot be added once" not in text, "what 2026.16.0b1 said, and is no longer so"


@pytest.mark.parametrize("language", LANGUAGES)
def test_every_language_says_both_things_about_the_stretch_and_names_the_counters(
    language: str,
) -> None:
    strings = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
    step = strings["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["step"]["replaced_choice"]
    assert step["description"].count("{stretch_note}") == 1
    common = strings["common"]
    for key in ("replaced_stretch_read", "replaced_stretch_not_read"):
        assert "{old}" in common[key] and "{new}" in common[key], key
        assert common[key].count("{") == common[key].count("{old}") + common[key].count("{new}")
        if language != "en":
            assert common[key] != ENGLISH["common"][key], f"{key} is not translated"
    read = common["replaced_stretch_read"]
    assert "backfilled_from_recorder" in read and "gaps_not_read_back" in read
    assert "readings dropped" in read, "the sensor, by the name it has in every language"
    assert "backfilled_from_recorder" not in common["replaced_stretch_not_read"]


# --------------------------------------------------------------------------
# 2. A restart, or a reload, between the old entity going and the answer
# --------------------------------------------------------------------------


async def an_unsent_gap_of_the_old_meter_and_a_start_that_finds_it_gone(
    hass: HomeAssistant,
    server: Server,
    loaded,
    freezer,
    recorder,
    gap: list[int],
    pause=wait,
    spent: bool = False,
) -> tuple[MockConfigEntry, str]:
    """101 delivered; the entry not running while the meter records ``gap``; the meter removed; a start.

    ``spent``: with the day's allowance spent by then, so what is read back waits.
    """
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    recorder.record(old, "101", dt_util.utcnow())
    await wait(hass, freezer, 2)
    assert server.values(OLD_TAG) == [100.0, 101.0]

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
    for value in gap:
        freezer.tick(timedelta(seconds=2))
        recorder.record(old, str(value), dt_util.utcnow())
    freezer.tick(timedelta(seconds=60))
    remove(hass, old)
    freezer.tick(timedelta(seconds=60))
    server.spent = spent
    assert await hass.config_entries.async_setup(entry.entry_id)
    await pause(hass, freezer, 2)
    return entry, old


async def test_a_start_that_finds_the_old_entity_gone_still_reads_back_what_it_recorded(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """Its watermark was put under a name of its own at that start, and nobody read from it again."""
    entry, old = await an_unsent_gap_of_the_old_meter_and_a_start_that_finds_it_gone(
        hass, server, loaded, freezer, recorder, [102, 103]
    )
    await wait(hass, freezer, 5)
    assert server.values(OLD_TAG) == [100.0, 101.0, 102.0, 103.0], "read back, into the tag it has"
    assert server.tags == {OLD_TAG}, "and under no name made up for an entity that is gone"

    await watch(hass, entry).async_scan()
    new = await a_new_meter(hass, freezer, recorder)
    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 103.0, 3.0, 4.0]
    assert server.tags == {NEW_TAG}
    nothing_dropped(hass, entry)


async def test_what_such_a_start_read_back_and_could_not_deliver_is_kept_through_the_answer(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    entry, old = await an_unsent_gap_of_the_old_meter_and_a_start_that_finds_it_gone(
        hass, server, loaded, freezer, recorder, [102, 103], spent=True
    )
    await wait(hass, freezer, 5)
    assert [item.value for item in entry.runtime_data.forwarder._backfill] == [102.0, 103.0]

    await watch(hass, entry).async_scan()
    new = await a_new_meter(hass, freezer, recorder)
    await answer_yes(hass, entry, old, new)
    server.spent = False
    await wait(hass, freezer, 3601)
    await wait(hass, freezer, 5)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 103.0, 3.0, 4.0]
    assert server.sent_under(102.0) == [NEW_TAG]
    assert server.tags == {NEW_TAG}
    nothing_dropped(hass, entry)


async def test_what_such_a_start_had_not_read_back_by_the_answer_is_counted(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder, monkeypatch, caplog
) -> None:
    monkeypatch.setattr("custom_components.tag_historian.forwarder.BACKFILL_BATCH_SIZE", 2)

    async def pause(hass: HomeAssistant, freezer, seconds: float) -> None:
        # Not for the background tasks: the catch-up is one, and it is waiting for room.
        freezer.tick(timedelta(seconds=seconds))
        async_fire_time_changed(hass, dt_util.utcnow())
        await hass.async_block_till_done()

    entry, old = await an_unsent_gap_of_the_old_meter_and_a_start_that_finds_it_gone(
        hass, server, loaded, freezer, recorder, [102, 103, 104, 105], pause, spent=True
    )
    await pause(hass, freezer, 5)
    assert [item.value for item in entry.runtime_data.forwarder._backfill] == [102.0, 103.0]

    await watch(hass, entry).async_scan()
    await pause(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    await answer_yes(hass, entry, old, new)
    server.spent = False
    await wait(hass, freezer, 3601)
    await wait(hass, freezer, 5)

    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 103.0, 3.0]
    assert async_get_stats(hass, entry.entry_id).gaps_not_read == 1, "104 and 105: counted"
    assert f"{old} was replaced by {new} before everything" in caplog.text


async def test_a_removed_entitys_gap_ends_where_a_successor_given_its_id_begins(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """The old meter removed and the new one given its id: what is recorded under it is two entities'."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await report(hass, freezer, old, 101)
    recorder.record(old, "101", dt_util.utcnow())
    await wait(hass, freezer, 2)

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
    freezer.tick(timedelta(seconds=2))
    recorder.record(old, "102", dt_util.utcnow())
    freezer.tick(timedelta(seconds=60))
    remove(hass, old)
    freezer.tick(timedelta(seconds=60))
    successor = er.async_get(hass).async_get_or_create(
        "sensor", "test", "unique-successor", suggested_object_id="old_meter"
    )
    assert successor.entity_id == old
    freezer.tick(timedelta(seconds=2))
    hass.states.async_set(old, "7")
    recorder.record(old, "7", dt_util.utcnow())
    freezer.tick(timedelta(seconds=60))
    assert await hass.config_entries.async_setup(entry.entry_id)
    await wait(hass, freezer, 5)

    assert server.values(OLD_TAG) == [100.0, 101.0, 102.0], "the old meter's, and not the successor's 7 as its own"
    nothing_dropped(hass, entry)


# --------------------------------------------------------------------------
# 3. "Yes" while the entry is not running
# --------------------------------------------------------------------------


async def test_yes_while_the_entry_is_not_running_is_refused_before_anything_is_asked(
    hass: HomeAssistant, server: Server, loaded, freezer, monkeypatch
) -> None:
    """Half an answer: the tag renamed, the selection changed, and what was saved left to stray.

    Nothing was ever stored under the old name here, so it is no former name:
    the reading the last run saved went out under it at the next start, a tag
    for an entity that is gone.
    """
    monkeypatch.setattr(f"{REPLACEMENTS}.REPLACEMENT_ENTRY_WAIT_SECONDS", 0)
    server.spent = True
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 102)
    await wait(hass, freezer, 2)
    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    assert await watch(hass, entry).async_scan() == [(old, new)]
    issue = card(hass, entry, old, new)
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()

    flow = await fix_flow(hass, issue)
    result = await flow.async_step_keep_years()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "not_loaded"
    assert server.former == {}, "Tag Historian was not asked"
    assert entry.options[CONF_ENTITIES] == [old], "and nothing was changed"
    assert card(hass, entry, old, new) is not None, "the card stays"
    said = ENGLISH["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"]["not_loaded"]
    assert "nothing was asked of Tag Historian and nothing was changed" in said

    # Running again, the same card does all of it.
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await answer_yes(hass, entry, old, new)
    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.tags == {NEW_TAG}, "no tag for the entity that is gone"
    assert server.values(NEW_TAG) == [100.0, 102.0, 3.0, 4.0]
    nothing_dropped(hass, entry)


async def test_yes_during_a_reload_waits_for_the_entry(
    hass: HomeAssistant, server: Server, loaded, freezer
) -> None:
    """An option changed a moment ago: the entry is back in seconds, and the answer is given then."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    await wait(hass, freezer, 2)
    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    assert await watch(hass, entry).async_scan() == [(old, new)]
    flow = await fix_flow(hass, card(hass, entry, old, new))

    assert await hass.config_entries.async_unload(entry.entry_id)
    # Not one of Home Assistant's own tasks: those are waited for below.
    answer = asyncio.ensure_future(flow.async_step_keep_years())
    for _ in range(50):
        await asyncio.sleep(0)
    assert not answer.done(), "it waits"
    assert server.former == {}

    assert await hass.config_entries.async_setup(entry.entry_id)
    await wait(hass, freezer, 1)
    result = await answer
    await hass.async_block_till_done(wait_background_tasks=True)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_ENTITIES] == [new]
    assert server.values(NEW_TAG) == [100.0, 101.0]


async def test_an_entry_that_stops_while_tag_historian_is_asked_changes_nothing_here_and_can_be_answered_again(
    hass: HomeAssistant, server: Server, loaded, freezer, monkeypatch
) -> None:
    monkeypatch.setattr(f"{REPLACEMENTS}.REPLACEMENT_ENTRY_WAIT_SECONDS", 0)
    server.spent = True
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 102)
    await wait(hass, freezer, 2)
    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    assert await watch(hass, entry).async_scan() == [(old, new)]
    client = entry.runtime_data.client
    asked: list[tuple[str, str]] = []

    async def _stops_meanwhile(old_tag: str, new_tag: str) -> LineageResult:
        asked.append((old_tag, new_tag))
        if len(asked) == 1:
            assert await hass.config_entries.async_unload(entry.entry_id)
        return LineageResult(LineageOutcome.NOT_FOUND, "No such tag.")

    client.async_rename_tag.side_effect = _stops_meanwhile
    flow = await fix_flow(hass, card(hass, entry, old, new))
    result = await flow.async_step_keep_years()

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "stopped_meanwhile"
    assert entry.state is ConfigEntryState.NOT_LOADED
    assert entry.options[CONF_ENTITIES] == [old], "the selection is not changed without the forwarder"
    assert card(hass, entry, old, new) is not None
    said = ENGLISH["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"]["stopped_meanwhile"]
    assert "nothing was changed in Home Assistant, and the card stays" in said

    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await answer_yes(hass, entry, old, new)
    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert len(asked) == 2, "asked again, for what is done already"
    assert server.tags == {NEW_TAG}, "no tag for the entity that is gone"
    assert server.values(NEW_TAG) == [100.0, 102.0, 3.0, 4.0]
    nothing_dropped(hass, entry)


@pytest.mark.parametrize("language", LANGUAGES)
def test_every_language_says_why_an_answer_was_not_taken(language: str) -> None:
    strings = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
    aborts = strings["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"]
    english = ENGLISH["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"]
    for reason in ("not_loaded", "stopped_meanwhile"):
        assert aborts[reason] and "{" not in aborts[reason], reason
        if language != "en":
            assert aborts[reason] != english[reason], f"{reason} is not translated"
    assert aborts["not_loaded"] != aborts["stopped_meanwhile"]


def test_the_readme_says_what_the_card_and_the_code_do() -> None:
    readme = (TRANSLATIONS_DIR.parents[2] / "README.md").read_text(encoding="utf-8")
    section = " ".join(readme.split("## When you replace a device")[1].split("\n## ")[0].split())

    assert REPLACEMENT_ENTRY_WAIT_SECONDS == 30 and "up to half a minute" in section
    for claim in (
        "is read from Home Assistant's recorder and sent to the one series as well",
        "count against the day's allowance",
        "nothing older than that is sent, so nothing is stored twice",
        "`backfilled_from_recorder` on the \"readings dropped\" sensor counts what was read back",
        "What the recorder no longer has cannot be read",
        "`purge_keep_days`",
        "also when Home Assistant was restarted or the entry reloaded after the entity was removed",
        "it changes nothing and says so, and the card stays",
    ):
        assert claim in section, claim
    assert "cannot be added once the two are one series" not in section, "what b1 said"


# --------------------------------------------------------------------------
# 4. A gap counted that was not one
# --------------------------------------------------------------------------


async def test_a_pass_waiting_for_another_reason_is_not_a_gap_of_the_old_entity(
    hass: HomeAssistant, server: Server, loaded, freezer, recorder
) -> None:
    """Everything the old meter recorded was sent; a catch-up pass is due for something else.

    Another entity's reading the full buffer let go of, a start that has not
    reached Tag Historian yet: "a gap not read back" was counted for the old
    entity whenever a pass was running or waiting at all.
    """
    entry, old = await an_old_meter_that_went(hass, loaded, freezer, recorder)
    new = await a_new_meter(hass, freezer, recorder)
    entry.runtime_data.forwarder._backfill_wanted = True

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)

    assert async_get_stats(hass, entry.entry_id).gaps_not_read == 0
    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0]
    nothing_dropped(hass, entry)
