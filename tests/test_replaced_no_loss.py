"""A device replaced, answered "Yes" on the card: what the forwarder still held of the old one.

Two things meet here that were built apart. The card's "Yes"
(replacements.py) asks Tag Historian to keep the old entity's history under
the new entity's name and then puts the new entity in the old one's place in
the selection, which reloads the entry. And the forwarder (forwarder.py)
keeps things per entity across exactly such a reload: a reading it could not
deliver yet, the newest reading the minimum interval held back, how far Tag
Historian has answered for each entity, the pace of the power sensors - and
the history import keeps where it got to with each (importer.py).

The stand-in is a Tag Historian that keeps what it takes under the tag it
belongs to: a name that was renamed or merged away is a former name, and what
is sent under it is stored in the tag it became, as the real one does. Each
test asks what the reader of the card would: is every reading of the old
device in the one history, once, and does the new device simply carry on.
"""

# ruff: noqa: F811
from __future__ import annotations

from datetime import timedelta
from unittest.mock import patch

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import async_get_stats
from custom_components.tag_historian.api import (
    LineageOutcome,
    LineageResult,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import (
    CONF_ENTITIES,
    CONF_FAST_POWER,
    CONF_MIN_INTERVAL,
    FAST_POWER_INTERVAL_SECONDS,
    STORAGE_KEY_IMPORT,
    STORAGE_VERSION,
)
from custom_components.tag_historian.importer import STATUS_FINISHED
from custom_components.tag_historian.line_protocol import tag_name_for_entity

from .conftest import make_client
from .test_persistence import recorder  # noqa: F401 - the fixture is used by name
from .test_replacements import (
    CLIENT_PATHS,
    card,
    fix_flow,
    make_entry,
    register,
    remove,
    watch,
)

OLD_TAG = "sensor.old_meter"
NEW_TAG = "sensor.new_meter"
DROPPED = (
    "dropped_overflow",
    "dropped_quota",
    "dropped_shutdown",
    "dropped_inflight",
    "dropped_not_numeric",
    "gaps_not_read",
)


def _name(line: str) -> str:
    tags = dict(part.split("=", 1) for part in line.split(" ")[0].split(",")[1:])
    return f"{tags['domain']}.{tags['entity_id']}"


def _value(line: str) -> float:
    return float(line.split(" ")[1].split(",")[0].removeprefix("value="))


class TagHistorian:
    """Keeps every line it takes, under the tag it belongs to; renames and merges as the API does."""

    def __init__(self) -> None:
        # (the tag it is stored in, the name it was sent under, the line)
        self.stored: list[tuple[str, str, str]] = []
        self.former: dict[str, str] = {}
        # The day's allowance is spent: nothing is taken, and the wait is long.
        self.spent = False

    @property
    def tags(self) -> set[str]:
        return {tag for tag, _, _ in self.stored}

    def values(self, tag: str) -> list[float]:
        return [_value(line) for stored_in, _, line in self.stored if stored_in == tag]

    def sent_under(self, value: float) -> list[str]:
        return [name for _, name, line in self.stored if _value(line) == value]

    async def async_write(self, body: str) -> WriteResult:
        if self.spent:
            return WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=3600, message="spent")
        for line in body.splitlines():
            name = _name(line)
            self.stored.append((self.former.get(name, name), name, line))
        return WriteResult(WriteOutcome.OK)

    async def async_get_newest_readings(self) -> dict[str, float | None]:
        newest: dict[str, float | None] = {}
        for tag, _, line in self.stored:
            stamp = float(line.rsplit(" ", 1)[1])
            newest[tag] = max(stamp, newest.get(tag) or 0.0)
        return newest

    def _join(self, old: str, new: str) -> LineageResult:
        self.former[old] = new
        self.stored = [(new if tag == old else tag, name, line) for tag, name, line in self.stored]
        return LineageResult(LineageOutcome.DONE)

    async def async_rename_tag(self, old: str, new: str) -> LineageResult:
        if old not in self.tags:
            return LineageResult(LineageOutcome.NOT_FOUND, "No such tag.")
        if new in self.tags:
            return LineageResult(LineageOutcome.TARGET_EXISTS, "A tag of that name exists.")
        return self._join(old, new)

    async def async_merge_tags(self, old: str, new: str) -> LineageResult:
        return self._join(old, new)


@pytest.fixture
def server() -> TagHistorian:
    return TagHistorian()


@pytest.fixture
async def loaded(hass: HomeAssistant, server: TagHistorian):
    """Set an entry up against the stand-in, and unload it afterwards."""
    client = make_client()
    client.async_write.side_effect = server.async_write
    client.async_get_newest_readings.side_effect = server.async_get_newest_readings
    client.async_rename_tag.side_effect = server.async_rename_tag
    client.async_merge_tags.side_effect = server.async_merge_tags
    entries: list[MockConfigEntry] = []

    async def _load(entry: MockConfigEntry) -> MockConfigEntry:
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        entries.append(entry)
        return entry

    with patch(CLIENT_PATHS[0], return_value=client), patch(CLIENT_PATHS[1], return_value=client):
        yield _load
        for entry in entries:
            if hass.config_entries.async_get_entry(entry.entry_id) and entry.state.recoverable:
                await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def wait(hass: HomeAssistant, freezer, seconds: float) -> None:
    freezer.tick(timedelta(seconds=seconds))
    async_fire_time_changed(hass, dt_util.utcnow())
    await hass.async_block_till_done(wait_background_tasks=True)


async def report(hass: HomeAssistant, freezer, entity_id: str, value, seconds: float = 2, **attributes) -> None:
    await wait(hass, freezer, seconds)
    hass.states.async_set(entity_id, str(value), attributes or None)
    await hass.async_block_till_done()


async def answer_yes(hass: HomeAssistant, entry: MockConfigEntry, old: str, new: str) -> None:
    assert await watch(hass, entry).async_scan() == [(old, new)]
    flow = await fix_flow(hass, card(hass, entry, old, new))
    result = await flow.async_step_keep_years()
    await hass.async_block_till_done(wait_background_tasks=True)
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_ENTITIES] == [new]


def nothing_dropped(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    stats = async_get_stats(hass, entry.entry_id)
    assert {name: getattr(stats, name) for name in DROPPED} == dict.fromkeys(DROPPED, 0)


# --------------------------------------------------------------------------
# A reading of the old entity still in the buffer
# --------------------------------------------------------------------------


async def test_a_reading_of_the_old_entity_still_held_is_in_the_one_history_once(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    """The allowance was spent before the old meter went: its last reading waits, through the answer."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    await wait(hass, freezer, 2)
    assert server.values(OLD_TAG) == [100.0, 101.0]

    server.spent = True
    await report(hass, freezer, old, 102)
    await wait(hass, freezer, 2)
    assert server.values(OLD_TAG) == [100.0, 101.0], "held, not taken"

    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    await answer_yes(hass, entry, old, new)
    assert entry.runtime_data.forwarder.stats.queued == 2, (
        "still held by the reloaded entry, with what the new one stands at"
    )

    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.tags == {NEW_TAG}
    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 3.0, 4.0], (
        "every reading once, in the one history"
    )
    assert server.sent_under(102.0) == [NEW_TAG], "under the name the history has now"
    nothing_dropped(hass, entry)


async def test_a_held_reading_of_an_old_entity_with_no_tag_does_not_start_one(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    """Nothing was ever stored under the old name, so there is no former name to catch it.

    Sent under the old name, the held reading would start a tag for an entity
    that is gone - one more on the plan - beside the one its successor writes to.
    """
    server.spent = True
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 102)
    await wait(hass, freezer, 2)
    assert server.tags == set()

    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    await answer_yes(hass, entry, old, new)

    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.tags == {NEW_TAG}, "no tag for the entity that is gone"
    assert server.values(NEW_TAG) == [100.0, 102.0, 3.0, 4.0]
    nothing_dropped(hass, entry)


async def test_a_held_reading_goes_into_the_tag_the_two_were_merged_into(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    """The new meter was selected by hand already and has a tag: the two are merged, the held reading with them."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    await wait(hass, freezer, 2)

    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    hass.config_entries.async_update_entry(
        entry, options={**entry.options, CONF_ENTITIES: [old, new]}
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)
    assert server.values(NEW_TAG) == [3.0, 4.0]

    server.spent = True
    await report(hass, freezer, new, 5)
    await wait(hass, freezer, 2)
    await answer_yes(hass, entry, old, new)

    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 6)
    await wait(hass, freezer, 2)

    assert server.tags == {NEW_TAG}
    assert sorted(server.values(NEW_TAG)) == [3.0, 4.0, 5.0, 6.0, 100.0, 101.0]
    nothing_dropped(hass, entry)


# --------------------------------------------------------------------------
# The reading the minimum interval held back
# --------------------------------------------------------------------------


async def test_the_old_entitys_last_reading_held_back_by_the_interval_is_sent_and_the_new_one_starts_fresh(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    """The value the old device ended on is in the history, and its interval is not the new one's."""
    old = register(hass, "old_meter")
    entry = make_entry(hass, [old])
    hass.config_entries.async_update_entry(
        entry, options={**entry.options, CONF_MIN_INTERVAL: 600}
    )
    await loaded(entry)
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101, seconds=700)
    await report(hass, freezer, old, 102, seconds=10)
    await wait(hass, freezer, 2)
    assert server.values(OLD_TAG) == [100.0, 101.0], "102 waits for the interval"

    remove(hass, old)
    await wait(hass, freezer, 20)
    new = register(hass, "new_meter", value="3")
    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 2)

    # The new entity's first reading, what it stands at, waits for nobody's interval,
    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 3.0], "what the old device ended on, once"
    assert async_get_stats(hass, entry.entry_id).dropped_throttled == 0

    # and from then on the interval is its own, its last held reading too.
    await report(hass, freezer, new, 4, seconds=10)
    await wait(hass, freezer, 2)
    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 3.0]
    await wait(hass, freezer, 600)
    await wait(hass, freezer, 2)
    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 3.0, 4.0]
    assert server.tags == {NEW_TAG}
    nothing_dropped(hass, entry)


# --------------------------------------------------------------------------
# Power sensors more often
# --------------------------------------------------------------------------

POWER = {"device_class": "power", "unit_of_measurement": "W", "state_class": "measurement"}


async def test_a_replaced_power_sensor_keeps_the_power_sensors_pace(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    kind = {"device_class": "power", "unit": "W", "state_class": "measurement"}
    old = register(hass, "old_meter", value=None, **kind)
    hass.states.async_set(old, "500", POWER)
    entry = make_entry(hass, [old])
    hass.config_entries.async_update_entry(
        entry, options={**entry.options, CONF_MIN_INTERVAL: 60, CONF_FAST_POWER: True}
    )
    await loaded(entry)
    assert entry.runtime_data.forwarder._power_interval == FAST_POWER_INTERVAL_SECONDS
    await watch(hass, entry).async_scan()
    for value in (501, 502, 503):
        await report(hass, freezer, old, value, seconds=FAST_POWER_INTERVAL_SECONDS, **POWER)
    await wait(hass, freezer, 2)
    assert server.values(OLD_TAG) == [500.0, 501.0, 502.0, 503.0]

    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value=None, **kind)
    hass.states.async_set(new, "10", POWER)
    await answer_yes(hass, entry, old, new)

    forwarder = entry.runtime_data.forwarder
    assert forwarder._power_interval == FAST_POWER_INTERVAL_SECONDS
    assert forwarder.daily_limit is not None, "what a start in an outage goes by is still kept"
    for value in (11, 12, 13):
        await report(hass, freezer, new, value, seconds=FAST_POWER_INTERVAL_SECONDS, **POWER)
    await wait(hass, freezer, 2)
    assert server.values(NEW_TAG) == [500.0, 501.0, 502.0, 503.0, 10.0, 11.0, 12.0, 13.0]
    assert async_get_stats(hass, entry.entry_id).dropped_throttled == 0
    nothing_dropped(hass, entry)


# --------------------------------------------------------------------------
# What the new entity measured before the answer, and the catch-up
# --------------------------------------------------------------------------


async def test_what_the_new_entity_measured_before_the_answer_is_read_from_when_it_began_and_the_old_watermark_is_not_its(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer, recorder
) -> None:
    """What the card says of it, held to the code.

    2026.16.0b1 sent the new entity from when it was selected, and said on
    the card that what it had measured before could not be added. It is in
    the recorder: the catch-up reads the new entity's gap from when the old
    one went away - here from when the new device was fitted, an hour later -
    and not from the old entity's watermark, which stays the old entity's.
    The history import is given the same line to stop at
    (tests/test_replaced_stretch.py has the rest of it).
    """
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    recorder.record(old, "101", dt_util.utcnow())
    await wait(hass, freezer, 2)
    assert server.values(OLD_TAG) == [100.0, 101.0]
    acknowledged = entry.runtime_data.forwarder._acked[old]

    remove(hass, old)
    await wait(hass, freezer, 60)
    await watch(hass, entry).async_scan()  # the look that finds it gone
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    fitted = dt_util.utcnow().timestamp()
    recorder.record(new, "3", dt_util.utcnow())
    for value in (4, 5):
        await report(hass, freezer, new, value, seconds=600)
        recorder.record(new, str(value), dt_util.utcnow())
    await wait(hass, freezer, 600)
    answered = dt_util.utcnow().timestamp()
    await answer_yes(hass, entry, old, new)

    forwarder = entry.runtime_data.forwarder
    assert forwarder.history_boundary(new) == pytest.approx(fitted, abs=5), "the import stops there"
    await wait(hass, freezer, 120)

    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 4.0, 5.0], "what the recorder has of it, once"
    assert all(start.timestamp() >= fitted - 5 for entity_id, start, _ in recorder.reads if entity_id == new)
    assert [entity_id for entity_id, _, _ in recorder.reads if entity_id == old and _.timestamp() > answered] == []
    assert forwarder._acked[old] == acknowledged, "the old entity's watermark stays its own"

    # And from the answer on, nothing is missed.
    await report(hass, freezer, new, 6)
    recorder.record(new, "6", dt_util.utcnow())
    await wait(hass, freezer, 2)
    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 4.0, 5.0, 6.0]
    assert forwarder.history_boundary(new) is None, "acknowledged: Tag Historian's own line from here"
    nothing_dropped(hass, entry)


# --------------------------------------------------------------------------
# Where the history import got to
# --------------------------------------------------------------------------


async def test_where_the_import_got_to_with_the_old_entity_is_not_taken_for_the_new_ones(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    """An import that brought the old entity's history is its own: the new entity is in none of it."""
    old = register(hass, "old_meter")
    entry = make_entry(hass, [old])
    started = dt_util.utcnow()
    saved = {
        "status": STATUS_FINISHED,
        "import_id": "an-import",
        "started_at": started.isoformat(),
        "entities": [old],
        "done": [old],
        "cursor": {old: started.timestamp() - 60},
        "ends": {old: started.timestamp()},
        "statistics": True,
        "phase": "readings",
        "hours_cursor": {old: started.timestamp() - 86400 * 400},
        "statistics_done": [old],
        "statistics_started_at": started.isoformat(),
        "stored": 1234,
        "finished_at": started.isoformat(),
    }
    await Store(hass, STORAGE_VERSION, STORAGE_KEY_IMPORT.format(entry_id=entry.entry_id)).async_save(
        dict(saved)
    )
    await loaded(entry)
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    await wait(hass, freezer, 2)

    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    await answer_yes(hass, entry, old, new)

    progress = entry.runtime_data.importer.progress
    assert not entry.runtime_data.importer.running
    for name, value in saved.items():
        assert getattr(progress, name) == value, name
    assert tag_name_for_entity(new) == NEW_TAG
    assert new not in (*progress.entities, *progress.done, *progress.cursor, *progress.hours_cursor)


# --------------------------------------------------------------------------
# What the catch-up had read back of the old entity, and what it had not
# --------------------------------------------------------------------------


async def _a_gap_of_the_old_meter_read_back_while_nothing_is_taken(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer, recorder, gap: list[int], pause=None
) -> tuple[MockConfigEntry, str]:
    """101 delivered, Home Assistant down while the meter reports ``gap``, up again with the allowance spent."""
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
    server.spent = True
    assert await hass.config_entries.async_setup(entry.entry_id)
    await (pause or wait)(hass, freezer, 2)
    await watch(hass, entry).async_scan()
    assert server.values(OLD_TAG) == [100.0, 101.0], "read back, and not taken"
    return entry, old


async def test_what_was_read_back_of_the_old_entity_and_not_yet_taken_is_in_the_one_history(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer, recorder
) -> None:
    """The catch-up had read the old meter's gap from the recorder; the allowance was spent.

    What is read back is not saved at a stop, because the next start reads it
    again. Not for the old entity: after "Yes" it is no longer selected, and
    nobody reads its gap again. 102 and 103 were gone, and no counter moved.
    """
    entry, old = await _a_gap_of_the_old_meter_read_back_while_nothing_is_taken(
        hass, server, loaded, freezer, recorder, [102, 103]
    )
    forwarder = entry.runtime_data.forwarder
    assert [(item.entity_id, item.value) for item in forwarder._backfill] == [
        (old, 102.0),
        (old, 103.0),
    ]

    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    await answer_yes(hass, entry, old, new)
    assert entry.runtime_data.forwarder.stats.queued == 2, "kept through the reload"

    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.tags == {NEW_TAG}
    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 103.0, 3.0, 4.0], "every reading once"
    assert server.sent_under(102.0) == [NEW_TAG]
    nothing_dropped(hass, entry)


async def test_what_was_not_read_back_of_the_old_entity_at_the_answer_is_counted(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer, recorder, monkeypatch, caplog
) -> None:
    """A gap longer than the catch-up reads ahead: the rest of it is not read after "Yes", and says so."""
    monkeypatch.setattr("custom_components.tag_historian.forwarder.BACKFILL_BATCH_SIZE", 2)

    async def pause(hass: HomeAssistant, freezer, seconds: float) -> None:
        # Not for the background tasks: the catch-up is one, and it is waiting for room.
        freezer.tick(timedelta(seconds=seconds))
        async_fire_time_changed(hass, dt_util.utcnow())
        await hass.async_block_till_done()

    entry, old = await _a_gap_of_the_old_meter_read_back_while_nothing_is_taken(
        hass, server, loaded, freezer, recorder, [102, 103, 104, 105], pause
    )
    forwarder = entry.runtime_data.forwarder
    assert [item.value for item in forwarder._backfill] == [102.0, 103.0]
    assert async_get_stats(hass, entry.entry_id).gaps_not_read == 0

    remove(hass, old)
    await pause(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    await answer_yes(hass, entry, old, new)

    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.tags == {NEW_TAG}
    assert server.values(NEW_TAG) == [100.0, 101.0, 102.0, 103.0, 3.0, 4.0]
    stats = async_get_stats(hass, entry.entry_id)
    assert stats.gaps_not_read == 1, "104 and 105 were never read: counted, not silent"
    assert f"{old} was replaced by {new} before everything" in caplog.text


async def test_an_answer_with_nothing_of_the_old_entity_left_to_read_counts_nothing(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer, recorder
) -> None:
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    recorder.record(old, "101", dt_util.utcnow())
    await wait(hass, freezer, 2)

    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    await answer_yes(hass, entry, old, new)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.values(NEW_TAG) == [100.0, 101.0, 3.0, 4.0]
    assert async_get_stats(hass, entry.entry_id).gaps_not_read == 0
    nothing_dropped(hass, entry)


# --------------------------------------------------------------------------
# A reload between the old entity going and the answer
# --------------------------------------------------------------------------


async def test_a_reload_between_the_removal_and_the_answer_starts_no_tag_either(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    """A restart during the outage with the card up, another option changed - and then "Yes".

    What a start finds saved for an entity that is gone it keeps under a name
    of its own, so it is never taken for a successor given the same id. The
    answer has to find it there too: it did not, and the held reading went
    out under the old name, the stray tag again.
    """
    server.spent = True
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 102)
    await wait(hass, freezer, 2)
    assert server.tags == set()

    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert [item.entity_id for item in entry.runtime_data.forwarder._queue] != [old]

    await answer_yes(hass, entry, old, new)

    server.spent = False
    await wait(hass, freezer, 3601)
    await report(hass, freezer, new, 4)
    await wait(hass, freezer, 2)

    assert server.tags == {NEW_TAG}, "no tag for the entity that is gone"
    assert server.values(NEW_TAG) == [100.0, 102.0, 3.0, 4.0]
    assert server.sent_under(102.0) == [NEW_TAG]
    nothing_dropped(hass, entry)


# --------------------------------------------------------------------------
# A Configure dialog left open over the answer
# --------------------------------------------------------------------------


async def test_a_configure_dialog_opened_before_the_answer_does_not_undo_it(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    """Opened with the old entity selected, finished after "Yes": it wrote the old selection back.

    The tag had been renamed and the old entity was gone, so nothing was sent
    for that history from then on, and nothing said so.
    """
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    await wait(hass, freezer, 2)
    remove(hass, old)
    await wait(hass, freezer, 3600)
    new = register(hass, "new_meter", value="3")

    client = make_client(tags={OLD_TAG})
    with patch(
        "custom_components.tag_historian.config_flow.TagHistorianClient", return_value=client
    ):
        result = await hass.config_entries.options.async_init(entry.entry_id)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {"next_step_id": "choose"}
        )
        assert result["type"] is FlowResultType.FORM

        await answer_yes(hass, entry, old, new)

        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {CONF_ENTITIES: [old], CONF_MIN_INTERVAL: 10}
        )
        while result["type"] is FlowResultType.FORM:
            result = await hass.config_entries.options.async_configure(result["flow_id"], {})
        await hass.async_block_till_done(wait_background_tasks=True)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "selection_changed"
    assert entry.options[CONF_ENTITIES] == [new], "the answer stands"
    assert entry.options[CONF_MIN_INTERVAL] == 0, "and nothing else of the stale dialog is written"


async def test_a_configure_dialog_with_nothing_changed_under_it_still_saves(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer
) -> None:
    old = register(hass, "old_meter")
    other = register(hass, "other_meter", in_area="Attic")
    entry = await loaded(make_entry(hass, [old]))
    client = make_client(tags={OLD_TAG})
    with patch(
        "custom_components.tag_historian.config_flow.TagHistorianClient", return_value=client
    ):
        result = await hass.config_entries.options.async_init(entry.entry_id)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {"next_step_id": "choose"}
        )
        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {CONF_ENTITIES: [old, other], CONF_MIN_INTERVAL: 10}
        )
        while result["type"] is FlowResultType.FORM:
            result = await hass.config_entries.options.async_configure(result["flow_id"], {})
        await hass.async_block_till_done(wait_background_tasks=True)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_ENTITIES] == [old, other]
    assert entry.options[CONF_MIN_INTERVAL] == 10
