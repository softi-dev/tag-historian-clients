"""An entity just chosen: the state it is in goes once, with the time it took it.

Home Assistant says nothing of a state that stays. An entity was therefore not
in Tag Historian until it next changed: the product number of a machine for
days, a door for as long as nobody opened it - while the setup had said it was
being sent. What the tests here ask: is it there at once; is it there ONCE,
whatever happens in between (a reload, a restart, a crash, an outage longer
than the buffer); does the history import stop where it begins; and is it asked
for again when the only thing missing was room for its tag. And at the end: is it
as it is, when what it became was let go of or refused.
"""

# ruff: noqa: F811
from __future__ import annotations

import asyncio
import copy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import issue_registry as ir
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import async_get_stats
from custom_components.tag_historian import forwarder as forwarder_module
from custom_components.tag_historian.api import (
    AliveAnswer,
    LastReading,
    LostReading,
    TagHistorianConnectionError,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import (
    CONF_API_KEY,
    CONF_ENTITIES,
    CONF_HOST,
    CONF_MIN_INTERVAL,
    DOMAIN,
    WATERMARK_SAVE_SECONDS,
)

from .conftest import STUB_ACCOUNT, STUB_QUOTA, make_client
from .test_importer import ImportClient, make_importer
from .test_no_loss import Server, drain, kill, later, missed, put, spin
from .test_persistence import (  # noqa: F401 - the fixtures are used by name
    DOOR,
    POWER,
    T0,
    _saved,
    entry,
    recorder,
    started,
)

CLIENT_PATH = "custom_components.tag_historian.TagHistorianClient"
PRODUCT = "sensor.product_number"
# What a tag stands at when Tag Historian has been told that its device is gone.
LOST = "lost"
# What the forwarder writes down.
FILE = "tag_historian.test_entry.forwarder"


def stood(hass: HomeAssistant, entity_id: str, value, since: timedelta, **attributes) -> float:
    """An entity that took this state so long ago, and has been in it since. When that was."""
    at = (dt_util.utcnow() - since).timestamp()
    hass.states.async_set(entity_id, str(value), attributes or None, timestamp=at)
    return at


class Account(Server):
    """A Tag Historian with room for so many tags. It refuses the rest of them by name."""

    def __init__(self, room: int = 100) -> None:
        super().__init__()
        self.limit = room
        # Its allowance for the day is used up, as it says itself when asked.
        self.spent = False
        self.refusals = 0
        # The tags its production lines go by, None while it has no line, and how
        # often it then wants to hear that Home Assistant is there.
        self.line: set[str] | None = None
        self.every: float = 60
        # Every time it was said: (when it came, the time it was said for).
        self.signs: list[tuple[int, int]] = []
        # Called before it is answered; may raise, wait or answer.
        self.before_a_sign = None
        # Called with the marks of loss of one request before they are taken;
        # may raise or wait, or answer which of them are ahead of its clock.
        self.before_a_mark = None
        # How many of them there were in each request it answered.
        self.mark_requests: list[int] = []
        # How often it was asked for the newest reading of its tags, and whose the key is.
        self.asked_what_was_last = 0
        self.asked_if_there = 0
        # The names its tags had before, and the ones they have now.
        self.former: dict[str, str] = {}
        self._settled = 0

    @staticmethod
    def name(line: str) -> str:
        tags = dict(part.split("=", 1) for part in line.split(" ")[0].split(",")[1:])
        return f"{tags['domain']}.{tags['entity_id']}"

    @property
    def tags(self) -> list[str]:
        return sorted({self.name(line) for line in self.stored})

    def _rows(self, *, lost: bool) -> list[tuple[str, float, int]]:
        return [
            (
                self.name(line),
                float(line.split(" ")[1].split(",")[0].removeprefix("value=")),
                int(line.rsplit(" ", 1)[1]),
            )
            for line in self.stored
            if line.startswith(f"{LOST},") is lost
        ]

    @property
    def readings(self) -> list[tuple[str, float, int]]:
        """(tag, value, second) of every reading stored, in the order it came."""
        return self._rows(lost=False)

    @property
    def marks(self) -> list[tuple[str, float, int]]:
        """(tag, value, second) of every mark of loss, in the order it came."""
        return self._rows(lost=True)

    def story(self, tag: str) -> list[tuple[float | str, int]]:
        """What it was told of a tag, in the order it came: (a value or LOST, when)."""
        marks, readings = iter(self.marks), iter(self.readings)
        rows = [
            (name, LOST, at) if line.startswith(f"{LOST},") else (name, value, at)
            for line in self.stored
            for name, value, at in [next(marks if line.startswith(f"{LOST},") else readings)]
        ]
        return [(what, at) for name, what, at in rows if name == tag]

    def shown(self, tag: str) -> float | str | None:
        """What a tag stands at: a value, or LOST.

        As Tag Historian keeps it. A reading that says what is stored last says
        nothing new and is not stored, so a mark from before it that comes after
        it is the last word.
        """
        kept: list[tuple[int, int, float | str]] = []
        for number, (what, at) in enumerate(self.story(tag)):
            if kept and at >= kept[-1][0] and what == kept[-1][2]:
                continue
            kept.append((at, number, what))
            kept.sort(key=lambda row: row[:2])
        return kept[-1][2] if kept else None

    def settle(self) -> None:
        """What is stored by now is not what the test is about."""
        self._settled = len(self.readings)

    @property
    def fresh(self) -> list[tuple[str, float, int]]:
        """The readings that came since then."""
        return self.readings[self._settled :]

    async def async_write(self, body: str) -> WriteResult:
        self.requests += 1
        if self.down:
            raise TagHistorianConnectionError("down")
        if self.before is not None and (answer := await self.before(body)) is not None:
            return answer
        refused: list[str] = []
        dropped = 0
        for line in body.splitlines():
            name = self.name(line)
            if name not in self.tags and len(self.tags) >= self.limit:
                dropped += 1
                if name not in refused:
                    refused.append(name)
                continue
            self.stored.append(line)
        if not dropped:
            return WriteResult(WriteOutcome.OK)
        self.refusals += dropped
        return WriteResult(
            WriteOutcome.PARTIAL_TAG_QUOTA,
            skipped_tags=refused,
            dropped_points=dropped,
            message=f"{dropped} points dropped: tag quota exceeded (new tags: {', '.join(refused)})",
        )

    async def async_validate(self) -> dict[str, object]:
        self.asked_if_there += 1
        if self.down:
            raise TagHistorianConnectionError("down")
        return STUB_ACCOUNT

    async def async_get_quota(self):
        if self.down:
            raise TagHistorianConnectionError("down")
        return replace(
            STUB_QUOTA,
            tag_limit=self.limit,
            current_tag_count=len(self.tags),
            measurements_today=(
                STUB_QUOTA.measurements_per_day_limit if self.spent else len(self.stored)
            ),
        )

    async def async_say_alive(self, at: datetime) -> AliveAnswer | None:
        if self.down:
            raise TagHistorianConnectionError("down")
        self.signs.append((int(dt_util.utcnow().timestamp()), int(at.timestamp())))
        if self.before_a_sign is not None:
            await self.before_a_sign()
        if self.line is None:
            return AliveAnswer(900, None)
        return AliveAnswer(self.every, frozenset(self.line))

    async def async_get_last_readings(self) -> dict[str, LastReading]:
        newest = await self.async_get_newest_readings()
        self.asked_what_was_last += 1
        last = {
            name: LastReading(float(at), value, None, name)
            for name, value, at in self.readings
            if at == newest[name]
        }
        return last | {was: last[now] for was, now in self.former.items() if now in last}

    async def async_mark_lost(self, readings: list[LostReading]) -> set[int]:
        await spin(5)
        if self.down:
            raise TagHistorianConnectionError("down")
        ahead: set[int] = set()
        if self.before_a_mark is not None:
            ahead = await self.before_a_mark(readings) or set()
        self.mark_requests.append(len(readings))
        for index, lost in enumerate(readings):
            if index not in ahead:
                domain, _, name = lost.tag.partition(".")
                self.stored.append(
                    f"{LOST},domain={domain},entity_id={name} value={lost.value} {lost.at}"
                )
        return ahead

    def rename(self, old: str, new: str) -> None:
        """A tag has another name from now on, and is still found by the one it had."""
        was, now = (f",entity_id={tag.partition('.')[2]} " for tag in (old, new))
        self.stored = [row.replace(was, now) for row in self.stored]
        self.former[old] = new


@pytest.fixture
def account() -> Account:
    return Account()


@pytest.fixture
async def chosen(hass: HomeAssistant, account: Account):
    """Set an entry up with a selection, against the account; unload it afterwards."""
    client = make_client()
    client.async_write.side_effect = account.async_write
    client.async_validate.side_effect = account.async_validate
    client.async_get_quota.side_effect = account.async_get_quota
    client.async_get_newest_readings.side_effect = account.async_get_newest_readings
    client.async_say_alive.side_effect = account.async_say_alive
    client.async_mark_lost.side_effect = account.async_mark_lost
    client.async_get_last_readings.side_effect = account.async_get_last_readings
    entries: list[MockConfigEntry] = []

    async def _choose(*entities: str, min_interval: int = 10) -> MockConfigEntry:
        made = MockConfigEntry(
            domain=DOMAIN,
            entry_id="test_entry",
            data={CONF_HOST: "api.taghistorian.com", CONF_API_KEY: "not-a-real-key"},
            options={CONF_ENTITIES: list(entities), CONF_MIN_INTERVAL: min_interval},
            unique_id="11111111-2222-3333-4444-555555555555",
        )
        made.add_to_hass(hass)
        entries.append(made)
        assert await hass.config_entries.async_setup(made.entry_id)
        await hass.async_block_till_done()
        return made

    with patch(CLIENT_PATH, return_value=client):
        yield _choose
        for made in entries:
            if made.state.recoverable:
                await hass.config_entries.async_unload(made.entry_id)
        await hass.async_block_till_done()


async def pass_time(hass: HomeAssistant, freezer, seconds: float) -> None:
    freezer.tick(timedelta(seconds=seconds))
    async_fire_time_changed(hass, dt_util.utcnow())
    await hass.async_block_till_done(wait_background_tasks=True)


async def restart(hass: HomeAssistant, made: MockConfigEntry, freezer, *entities: str) -> None:
    """Home Assistant stops cleanly and starts again: its states are gone, and come back one by one."""
    assert await hass.config_entries.async_unload(made.entry_id)
    await hass.async_block_till_done()
    for entity_id in entities:
        hass.states.async_remove(entity_id)
    freezer.tick(timedelta(seconds=60))
    assert await hass.config_entries.async_setup(made.entry_id)
    await hass.async_block_till_done()


# --------------------------------------------------------------------------
# There at once, and with its own time
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "now",
    [
        T0,
        datetime(2026, 10, 25, 1, 30, tzinfo=UTC),  # the night summer time ends in Europe
        datetime(2027, 1, 1, 0, 0, 5, tzinfo=UTC),
        datetime(2028, 3, 1, 0, 10, tzinfo=UTC),  # the day after a 29 February
    ],
    ids=lambda now: f"{now:%Y-%m-%d}",
)
async def test_what_is_chosen_at_the_setup_is_there_at_once_with_the_time_it_took_that_state(
    hass: HomeAssistant, account: Account, chosen, freezer, now: datetime
) -> None:
    freezer.move_to(now)
    product = stood(hass, PRODUCT, 33, timedelta(days=3))
    door = stood(hass, DOOR, "off", timedelta(hours=5))
    power = stood(hass, POWER, 1500, timedelta(seconds=2))

    made = await chosen(PRODUCT, DOOR, POWER)
    await pass_time(hass, freezer, 3)

    assert account.readings == [
        ("sensor.product_number", 33.0, int(product)),
        ("binary_sensor.back_door", 0.0, int(door)),
        ("sensor.house_power", 1500.0, int(power)),
    ]
    stats = async_get_stats(hass, made.entry_id)
    assert (stats.sent, stats.queued, stats.dropped_not_numeric) == (3, 0, 0)

    # Nothing changes, and nothing more goes for it.
    for _ in range(5):
        await pass_time(hass, freezer, 3600)
    assert len(account.stored) == 3


async def test_one_added_to_the_selection_gives_its_state_and_the_others_do_not_again(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    stood(hass, POWER, 1500, timedelta(minutes=5))
    door = stood(hass, DOOR, "on", timedelta(days=1))
    made = await chosen(POWER)
    await pass_time(hass, freezer, 3)
    assert account.tags == [POWER]

    hass.config_entries.async_update_entry(
        made, options={**made.options, CONF_ENTITIES: [POWER, DOOR]}
    )
    await hass.async_block_till_done()
    await pass_time(hass, freezer, 3)

    assert account.readings[1:] == [("binary_sensor.back_door", 1.0, int(door))]
    assert account.values() == [1500.0]


async def test_what_it_changes_to_next_comes_behind_it_and_inside_the_interval_waits(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """The present state is a reading like any other: the minimum interval runs from it."""
    freezer.move_to(T0)
    stood(hass, POWER, 1500, timedelta(seconds=1))
    stood(hass, DOOR, "off", timedelta(hours=1))
    made = await chosen(POWER, DOOR)
    hass.states.async_set(POWER, "1600")  # a second after 1500, and before anything was sent
    hass.states.async_set(DOOR, "on")
    await hass.async_block_till_done()
    await pass_time(hass, freezer, 3)

    assert account.values() == [1500.0], "1600 waits for the interval"
    assert account.values("back_door") == [0.0, 1.0], "in order, and nothing to wait for"
    await pass_time(hass, freezer, 10)
    await pass_time(hass, freezer, 3)
    assert account.values() == [1500.0, 1600.0]
    assert async_get_stats(hass, made.entry_id).dropped_throttled == 0


async def test_it_goes_to_the_tag_the_entity_sends_to(
    hass: HomeAssistant, entry: MockConfigEntry, freezer
) -> None:
    """Renamed in Home Assistant, and not yet in Tag Historian: no second tag for it (renames.py)."""
    freezer.move_to(T0)
    stood(hass, POWER, 7, timedelta(hours=1))
    server = Server()
    forwarder = forwarder_module.StateForwarder(
        hass, entry, server, [POWER], 0, send_as={POWER: "sensor.its_old_name"}
    )
    forwarder.async_start()
    await later(hass, 3)
    assert server.values("its_old_name") == [7.0]
    assert server.values() == []
    forwarder.async_stop()


# --------------------------------------------------------------------------
# Not in a state: nothing is made up
# --------------------------------------------------------------------------


@pytest.mark.parametrize("missing", ["unavailable", "unknown", None])
async def test_one_that_is_in_no_state_is_there_with_its_first_real_one(
    hass: HomeAssistant, account: Account, chosen, freezer, missing: str | None
) -> None:
    freezer.move_to(T0)
    if missing is not None:
        stood(hass, POWER, missing, timedelta(hours=1))
    made = await chosen(POWER)
    await pass_time(hass, freezer, 60)
    assert account.stored == []
    assert async_get_stats(hass, made.entry_id).dropped_not_numeric == 0

    hass.states.async_set(POWER, "12")
    await hass.async_block_till_done()
    at = int(dt_util.utcnow().timestamp())
    await pass_time(hass, freezer, 3)
    assert account.readings == [(POWER, 12.0, at)]


async def test_a_state_that_is_a_word_is_named_at_once_and_not_once_more_at_every_reload(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """It was named at its next change, which for a mode nobody touches is never."""
    freezer.move_to(T0)
    stood(hass, "sensor.washer_mode", "eco", timedelta(days=1))
    made = await chosen("sensor.washer_mode")
    stats = async_get_stats(hass, made.entry_id)
    assert (stats.dropped_not_numeric, stats.unstorable_entities) == (1, ["sensor.washer_mode"])

    for _ in range(3):
        assert await hass.config_entries.async_reload(made.entry_id)
        await hass.async_block_till_done()
    assert async_get_stats(hass, made.entry_id).dropped_not_numeric == 1

    hass.states.async_set("sensor.washer_mode", "cotton")
    await hass.async_block_till_done()
    assert async_get_stats(hass, made.entry_id).dropped_not_numeric == 2, "a change is counted, as it was"
    assert account.stored == []


async def test_nor_are_those_the_sensor_has_no_room_to_name(
    hass: HomeAssistant, account: Account, chosen, freezer, caplog
) -> None:
    """It names ten of them. The others are not new at every reload for that."""
    freezer.move_to(T0)
    modes = [f"sensor.mode_{number}" for number in range(forwarder_module.MAX_UNSTORABLE_NAMES + 3)]
    for mode in modes:
        stood(hass, mode, "eco", timedelta(days=1))
    made = await chosen(*modes)

    for _ in range(3):
        assert await hass.config_entries.async_reload(made.entry_id)
        await hass.async_block_till_done()
    assert async_get_stats(hass, made.entry_id).dropped_not_numeric == len(modes)
    said = [record for record in caplog.records if "is storing nothing for" in record.getMessage()]
    assert len(said) == len(modes)
    named = hass.states.get("sensor.tag_historian_readings_sent").attributes["entities_storing_nothing"]
    assert named == modes[: forwarder_module.MAX_UNSTORABLE_NAMES]


# --------------------------------------------------------------------------
# Once, whatever happens
# --------------------------------------------------------------------------


async def test_a_reload_and_a_restart_send_no_second_copy(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    stood(hass, PRODUCT, 33, timedelta(days=3))
    stood(hass, DOOR, "off", timedelta(hours=5))
    made = await chosen(PRODUCT, DOOR)
    await pass_time(hass, freezer, 3)
    first = list(account.stored)
    assert len(first) == 2

    for _ in range(3):
        assert await hass.config_entries.async_reload(made.entry_id)
        await hass.async_block_till_done()
        await pass_time(hass, freezer, 60)
    assert account.stored == first, "a reload finds them where they were"

    # A restart is another matter: Home Assistant takes the state anew, with a
    # time of its own, and that is a reading as it always was. One.
    await restart(hass, made, freezer, PRODUCT, DOOR)
    await pass_time(hass, freezer, 5)
    assert account.stored == first, "nothing while nothing is known of them"
    hass.states.async_set(PRODUCT, "33")
    await hass.async_block_till_done()
    at = int(dt_util.utcnow().timestamp())
    await pass_time(hass, freezer, 3)
    assert account.readings[2:] == [(PRODUCT, 33.0, at)]


async def test_after_a_new_key_each_gives_the_state_it_has_once_more(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """To Tag Historian a key is a sender, and what only the old one sent is not the new one's."""
    freezer.move_to(T0)
    stood(hass, PRODUCT, 33, timedelta(days=3))
    stood(hass, DOOR, "off", timedelta(hours=5))
    made = await chosen(PRODUCT, DOOR)
    await pass_time(hass, freezer, 3)
    first = list(account.readings)
    assert len(first) == 2

    hass.config_entries.async_update_entry(made, data={**made.data, CONF_API_KEY: "another"})
    for _ in range(3):
        assert await hass.config_entries.async_reload(made.entry_id)
        await hass.async_block_till_done()
        await pass_time(hass, freezer, 60)
    assert sorted(account.readings[2:]) == sorted(first), "the same readings, and once"


@pytest.mark.parametrize("recorded", [True, False])
async def test_after_a_new_key_what_changed_meanwhile_goes_once(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, recorded: bool
) -> None:
    """Whether the recorder has it as well, or leaves the entity out."""
    freezer.move_to(T0)
    stood(hass, PRODUCT, 33, timedelta(days=3))
    made = await chosen(PRODUCT)
    await pass_time(hass, freezer, 3)
    assert await hass.config_entries.async_unload(made.entry_id)
    freezer.tick(timedelta(seconds=30))
    stood(hass, PRODUCT, 50, timedelta())
    if recorded:
        recorder.record(PRODUCT, "50", dt_util.utcnow())
    freezer.tick(timedelta(seconds=30))
    hass.config_entries.async_update_entry(made, data={**made.data, CONF_API_KEY: "another"})
    assert await hass.config_entries.async_setup(made.entry_id)
    for _ in range(3):
        await pass_time(hass, freezer, 60)
    assert [value for _, value, _ in account.readings] == [33, 50]


async def test_one_that_was_there_before_this_listened_again_goes_once_after_a_restart(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """Its integration was faster than this one at the restart: no event for it, and no change since."""
    freezer.move_to(T0)
    stood(hass, POWER, "unavailable", timedelta(hours=1))
    made = await chosen(POWER)
    await pass_time(hass, freezer, 3)
    assert account.stored == []

    assert await hass.config_entries.async_unload(made.entry_id)
    freezer.tick(timedelta(seconds=30))
    hass.states.async_set(POWER, "12")
    at = int(dt_util.utcnow().timestamp())
    freezer.tick(timedelta(seconds=30))
    assert await hass.config_entries.async_setup(made.entry_id)
    await pass_time(hass, freezer, 3)
    assert account.readings == [(POWER, 12.0, at)]


@pytest.mark.parametrize("stored", [True, False], ids=["taken", "lost on the way"])
@pytest.mark.parametrize("states_kept", [True, False], ids=["states as they were", "states gone"])
async def test_a_crash_with_the_answer_not_saved_neither_doubles_nor_loses_it(
    hass: HomeAssistant, started, recorder, freezer, hass_storage, stored: bool, states_kept: bool
) -> None:
    """Killed within minutes of the setup: nothing on disk says whether it went."""
    freezer.move_to(T0)
    at = stood(hass, POWER, 1500, timedelta(hours=2))
    recorder.record(POWER, "1500", datetime.fromtimestamp(at, UTC))
    server = Server()

    async def _never_answered(body: str) -> None:
        if stored:
            server.stored.extend(body.splitlines())
        await asyncio.Event().wait()

    server.before = _never_answered
    forwarder = await started(server)
    await later(hass, 3)
    assert server.requests == 1
    kill(forwarder, hass_storage)
    assert _saved(hass_storage)["acked"] == {}
    server.before = None
    if not states_kept:
        hass.states.async_remove(POWER)

    freezer.tick(timedelta(seconds=90))
    await started(server)
    await drain(hass, freezer, 3)
    assert server.values() == [1500.0]
    assert [int(line.rsplit(" ", 1)[1]) for line in server.stored] == [int(at)]

    await put(hass, recorder, freezer, POWER, 1600)
    await drain(hass, freezer, 3)
    assert server.values() == [1500.0, 1600.0]


async def test_after_a_crash_what_tag_historian_cannot_say_it_has_is_counted_and_not_sent(
    hass: HomeAssistant, started, recorder, freezer, hass_storage
) -> None:
    """A loss that is counted is asked about, a doubled reading in somebody's history is not."""
    freezer.move_to(T0)
    stood(hass, POWER, "unavailable", timedelta(hours=1))
    server = Server()
    forwarder = await started(server, entities=[POWER, DOOR])
    await put(hass, recorder, freezer, DOOR, "on")
    await later(hass, 3)

    async def _never_answered(body: str) -> None:
        server.stored.extend(body.splitlines())
        await asyncio.Event().wait()

    server.before = _never_answered
    await put(hass, recorder, freezer, POWER, 1500)
    await later(hass, 3)
    assert server.values() == [1500.0]
    kill(forwarder, hass_storage)

    server.before = None
    server.cannot_tell = RuntimeError("not a list")
    freezer.tick(timedelta(seconds=90))
    again = await started(server, entities=[POWER, DOOR])
    await drain(hass, freezer, 10)
    assert server.values() == [1500.0]
    assert again.stats.dropped_inflight == 1
    await put(hass, recorder, freezer, POWER, 1600)
    await drain(hass, freezer, 2)
    assert server.values() == [1500.0, 1600.0]


async def test_after_a_crash_one_the_recorder_leaves_out_gives_the_state_it_has_now(
    hass: HomeAssistant, started, recorder, freezer, hass_storage
) -> None:
    """Tag Historian is asked first what it has; it has nothing, and no recorder would ever bring it."""
    freezer.move_to(T0)
    stood(hass, POWER, "unavailable", timedelta(hours=1))
    server = Server()
    forwarder = await started(server, entities=[POWER, DOOR])
    await put(hass, recorder, freezer, DOOR, "on")
    await later(hass, 3)
    kill(forwarder, hass_storage)

    freezer.tick(timedelta(seconds=60))
    hass.states.async_set(POWER, "12")
    at = int(dt_util.utcnow().timestamp())
    freezer.tick(timedelta(seconds=30))
    await started(server, entities=[POWER, DOOR])
    await drain(hass, freezer, 3)
    assert server.asked
    assert server.values() == [12.0]
    assert [int(line.rsplit(" ", 1)[1]) for line in server.stored if "house_power" in line] == [at]
    assert server.values("back_door") == [1.0]


async def test_an_outage_longer_than_the_buffer_right_after_the_setup_does_not_cost_it(
    hass: HomeAssistant, started, recorder, freezer, monkeypatch
) -> None:
    """Evicted for newer ones, like any reading, and read back from the recorder like any."""
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 3)
    freezer.move_to(T0)
    at = stood(hass, PRODUCT, 33, timedelta(days=3))
    recorder.record(PRODUCT, "33", datetime.fromtimestamp(at, UTC))
    server = Server()
    server.down = True
    forwarder = await started(server, entities=[PRODUCT, POWER])
    for value in range(1, 8):
        await put(hass, recorder, freezer, POWER, value)
    assert PRODUCT not in {item.entity_id for item in forwarder._queue}, "evicted"

    server.down = False
    await drain(hass, freezer, 10)
    assert server.values("product_number") == [33.0]
    assert [
        int(line.rsplit(" ", 1)[1]) for line in server.stored if "product_number" in line
    ] == [int(at)]
    server.everything_once(1, 7)


async def test_an_entity_sent_before_and_chosen_again_has_its_gap_read_back_and_nothing_twice(
    hass: HomeAssistant, started, recorder, freezer
) -> None:
    freezer.move_to(T0)
    server = Server()
    first = await started(server, entities=[POWER, DOOR])
    await put(hass, recorder, freezer, POWER, 1)
    await drain(hass, freezer, 2)
    await first.async_shutdown()

    without = await started(server, entities=[DOOR])
    missed(hass, recorder, freezer, POWER, 2)
    await drain(hass, freezer, 2)
    await without.async_shutdown()
    assert server.values() == [1.0]

    await started(server, entities=[POWER, DOOR])
    await drain(hass, freezer, 3)
    server.everything_once(1, 2)


async def test_tag_historian_unreachable_at_the_setup_holds_it_with_its_own_time(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    freezer.move_to(T0)
    account.down = True
    at = stood(hass, POWER, 1500, timedelta(hours=2))
    made = await chosen(POWER)
    await pass_time(hass, freezer, 30)
    stats = async_get_stats(hass, made.entry_id)
    assert (stats.queued, account.stored) == (1, [])
    assert await hass.config_entries.async_reload(made.entry_id)
    await pass_time(hass, freezer, 30)
    assert stats.queued == 1, "saved with the buffer, and not taken beside itself"

    account.down = False
    for _ in range(4):
        await pass_time(hass, freezer, 61)
    assert account.readings == [(POWER, 1500.0, int(at))]


# --------------------------------------------------------------------------
# With the import of history
# --------------------------------------------------------------------------


async def test_the_import_stops_where_it_begins_and_does_not_bring_it_too(
    hass: HomeAssistant, started, entry, recorder, freezer, monkeypatch
) -> None:
    """The recorder has the same reading. Whichever is first, the forwarder's or the import's."""

    async def _none(hass, statistic_ids) -> dict:
        return {}

    monkeypatch.setattr("custom_components.tag_historian.statistics.async_metadata", _none)
    freezer.move_to(datetime(2026, 10, 17, 12, 0, tzinfo=UTC))  # when the import's stand-in begins
    now = dt_util.utcnow()
    for days in (6, 5, 4):
        recorder.record(PRODUCT, str(days), now - timedelta(days=days))
    at = stood(hass, PRODUCT, 33, timedelta(days=3))
    recorder.record(PRODUCT, "33", datetime.fromtimestamp(at, UTC))
    server = Server()
    server.down = True
    forwarder = await started(server, entities=[PRODUCT])
    assert forwarder.history_boundary(PRODUCT) == pytest.approx(at, abs=1)

    client = ImportClient()
    importer = make_importer(hass, entry, client)
    importer._boundary = forwarder.history_boundary
    await importer.async_start([PRODUCT], None)
    task = importer._task
    assert task is not None
    await task
    assert [value for _, _, value in client.sent] == [6.0, 5.0, 4.0]

    server.down = False
    await drain(hass, freezer, 3)
    assert server.values("product_number") == [33.0]
    assert forwarder.history_boundary(PRODUCT) is None, "Tag Historian's own line from here"


# --------------------------------------------------------------------------
# With no room for its tag
# --------------------------------------------------------------------------


def quota_card(hass: HomeAssistant) -> bool:
    return any(
        issue.domain == DOMAIN and "tag_quota" in issue.issue_id
        for issue in ir.async_get(hass).issues.values()
    )


async def test_what_is_refused_a_tag_is_said_at_once_and_asked_for_again_when_there_is_room(
    hass: HomeAssistant, account: Account, chosen, freezer
) -> None:
    """A larger plan, and the machine's product number is there without waiting for the next product."""
    freezer.move_to(T0)
    account.limit = 1
    stood(hass, POWER, 1500, timedelta(minutes=1))
    product = stood(hass, PRODUCT, 33, timedelta(days=3))
    stood(hass, DOOR, "off", timedelta(hours=5))
    made = await chosen(POWER, PRODUCT, DOOR)
    await pass_time(hass, freezer, 3)
    stats = async_get_stats(hass, made.entry_id)
    assert account.tags == [POWER]
    assert (stats.sent, stats.dropped_quota) == (1, 2)
    assert stats.refused_tags == [PRODUCT, DOOR]
    assert quota_card(hass)

    # The quota is asked for every quarter of an hour. No room, nothing sent.
    for _ in range(3):
        await pass_time(hass, freezer, 15 * 60 + 5)
        await pass_time(hass, freezer, 5)
    assert (len(account.stored), account.refusals) == (1, 2)

    account.limit = 5
    await pass_time(hass, freezer, 15 * 60 + 5)
    await pass_time(hass, freezer, 5)
    assert account.tags == sorted([POWER, PRODUCT, DOOR])
    assert (PRODUCT, 33.0, int(product)) in account.readings, "with the time it took that state"
    assert not quota_card(hass)

    # And then they are like any other.
    for _ in range(3):
        await pass_time(hass, freezer, 15 * 60 + 5)
        await pass_time(hass, freezer, 5)
    assert await hass.config_entries.async_reload(made.entry_id)
    await pass_time(hass, freezer, 5)
    assert len(account.stored) == 3


async def test_the_reload_that_answers_the_quota_card_brings_them_too(
    hass: HomeAssistant, account: Account, chosen, freezer, hass_storage
) -> None:
    """It is remembered over a reload and a restart which they were."""
    freezer.move_to(T0)
    account.limit = 1
    stood(hass, POWER, 1500, timedelta(minutes=1))
    stood(hass, DOOR, "off", timedelta(hours=5))
    made = await chosen(POWER, DOOR)
    await pass_time(hass, freezer, 3)
    assert account.tags == [POWER]
    assert _saved(hass_storage)["no_room"] == [] or _saved(hass_storage)["no_room"] == [DOOR]

    assert await hass.config_entries.async_unload(made.entry_id)
    assert _saved(hass_storage)["no_room"] == [DOOR]
    account.limit = 5
    assert await hass.config_entries.async_setup(made.entry_id)
    await pass_time(hass, freezer, 5)
    assert account.tags == sorted([POWER, DOOR])
    assert len(account.stored) == 2
    assert await hass.config_entries.async_unload(made.entry_id)
    assert _saved(hass_storage)["no_room"] == []


async def test_one_taken_just_before_a_crash_is_not_asked_for_once_more(
    hass: HomeAssistant, started, recorder, freezer, hass_storage
) -> None:
    """The file still says it was refused; Tag Historian says that it has it."""
    freezer.move_to(T0)
    stood(hass, DOOR, "off", timedelta(hours=5))
    account = Account(room=0)
    forwarder = await started(account, entities=[DOOR])
    await later(hass, 3)
    await forwarder.async_shutdown()
    assert (_saved(hass_storage)["no_room"], account.stored) == ([DOOR], [])

    account.limit = 5

    async def _never_answered(body: str) -> None:
        account.stored.extend(body.splitlines())
        await asyncio.Event().wait()

    account.before = _never_answered
    freezer.tick(timedelta(seconds=60))
    second = await started(account, entities=[DOOR])
    await later(hass, 3)
    assert len(account.stored) == 1
    kill(second, hass_storage)

    account.before = None
    freezer.tick(timedelta(seconds=60))
    third = await started(account, entities=[DOOR])
    await drain(hass, freezer, 3)
    assert (len(account.stored), third._no_room) == (1, set())


async def test_not_while_the_recorder_is_read_for_the_same_entity(
    hass: HomeAssistant, started, recorder, freezer, monkeypatch
) -> None:
    """A gap that is being read may hold the present state: it is not sent beside it."""
    freezer.move_to(T0)
    account = Account(room=0)
    forwarder = await started(account)
    await put(hass, recorder, freezer, POWER, 1)
    await drain(hass, freezer, 2)
    assert forwarder._no_room == {POWER}
    account.limit = 5

    reading = asyncio.Event()

    async def _slow(hass, entity_id, start, end):
        await reading.wait()
        return await recorder.read(hass, entity_id, start, end)

    monkeypatch.setattr("custom_components.tag_historian.history.async_recorded_states", _slow)
    # Changed, and evicted before it was sent: only the recorder has it, and
    # it is what the entity still stands at.
    freezer.tick(timedelta(seconds=20))
    unlistened = forwarder._unsub_state
    assert unlistened is not None
    unlistened()
    forwarder._unsub_state = None
    hass.states.async_set(POWER, "2")
    recorder.record(POWER, "2", dt_util.utcnow())
    freezer.tick(timedelta(seconds=20))
    forwarder._request_backfill()
    await spin()
    forwarder.async_room()
    assert forwarder._held() == 0
    reading.set()
    await drain(hass, freezer, 2)
    forwarder.async_room()
    await drain(hass, freezer, 2)
    assert account.values() == [2.0], "once"


# --------------------------------------------------------------------------
# Let go of, or refused with the account: nothing is left on an older value
# --------------------------------------------------------------------------

SPENT = WriteResult(WriteOutcome.DAILY_QUOTA, retry_after=3600, message="spent")
FORBIDDEN = WriteResult(WriteOutcome.FORBIDDEN, message="Email address not verified")


def closed(account: Account, answer: WriteResult) -> None:
    async def no(_body: str) -> WriteResult:
        return answer

    account.before = no


def of(account: Account, tag: str) -> list[tuple[float, int]]:
    return [(value, at) for name, value, at in account.readings if name == tag]


@pytest.fixture
def shut(hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch):
    """A door is shut while the allowance is spent, and has then more behind it than the buffer holds."""

    async def _shut():
        monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
        freezer.move_to(T0)
        stood(hass, DOOR, "on", timedelta(minutes=5))
        stood(hass, POWER, 10, timedelta(minutes=1))
        entry = await chosen(DOOR, POWER, min_interval=0)
        await pass_time(hass, freezer, 5)
        closed(account, SPENT)
        await put(hass, recorder, freezer, DOOR, "off")
        at = int(dt_util.utcnow().timestamp())
        await pass_time(hass, freezer, 5)
        for value in range(11, 17):
            await put(hass, recorder, freezer, POWER, value)
        assert [value for value, _ in of(account, DOOR)] == [1.0]
        assert entry.runtime_data.forwarder.stats.dropped_overflow == 3, "the door, and two more"
        return entry, at

    return _shut


@pytest.mark.parametrize("meanwhile", ["nothing", "a reload", "a crash"])
async def test_a_door_shut_while_the_allowance_was_spent_does_not_stand_open_after_it(
    hass: HomeAssistant, account: Account, shut, freezer, hass_storage, meanwhile: str
) -> None:
    """It was let go of for good, and Home Assistant says nothing more of a door that stays shut."""
    entry, at = await shut()
    if meanwhile == "a reload":
        assert await hass.config_entries.async_reload(entry.entry_id)
    elif meanwhile == "a crash":
        await pass_time(hass, freezer, WATERMARK_SAVE_SECONDS + 1)
        disk = copy.deepcopy(hass_storage[FILE])
        assert await hass.config_entries.async_unload(entry.entry_id)
        hass_storage[FILE] = disk  # as it was last written: without the buffer
        assert await hass.config_entries.async_setup(entry.entry_id)
    account.before = None
    for _ in range(8):
        await pass_time(hass, freezer, 900)
    assert of(account, DOOR)[1:] == [(0.0, at)], "once, and with the time at which it was shut"
    assert [value for value, _ in of(account, POWER)] == [10.0, 13.0, 14.0, 15.0, 16.0]

    for value in ("20", "21"):
        hass.states.async_set(POWER, value)
        await pass_time(hass, freezer, 20)
    assert len(of(account, DOOR)) == 2, "and not once more with every batch"


async def test_where_something_newer_is_held_that_is_what_goes(
    hass: HomeAssistant, account: Account, shut, recorder, freezer
) -> None:
    await shut()
    await put(hass, recorder, freezer, DOOR, "on")
    await put(hass, recorder, freezer, DOOR, "off")
    account.before = None
    for _ in range(5):
        await pass_time(hass, freezer, 900)
    assert [value for value, _ in of(account, DOOR)] == [1.0, 1.0, 0.0]


async def test_where_the_interval_holds_one_back_that_is_what_goes(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch
) -> None:
    """Sent as the state it is in as well, it would come twice, and the first time too soon."""
    freezer.move_to(T0)
    still = [f"sensor.valve_{number}" for number in range(4)]
    for entity_id in [DOOR, *still]:
        stood(hass, entity_id, "on" if entity_id == DOOR else 1, timedelta(minutes=5))
    entry = await chosen(DOOR, *still, min_interval=60)
    await pass_time(hass, freezer, 5)
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
    closed(account, SPENT)
    await put(hass, recorder, freezer, DOOR, "off", 5)
    off = int(dt_util.utcnow().timestamp())
    await pass_time(hass, freezer, 5)
    for entity_id in still:
        await put(hass, recorder, freezer, entity_id, 2, 5)
    await put(hass, recorder, freezer, DOOR, "on", 5)
    on = int(dt_util.utcnow().timestamp())
    assert entry.runtime_data.forwarder.stats.dropped_overflow == 1

    account.before = None
    entry.runtime_data.forwarder.async_quota_read(STUB_QUOTA)
    for _ in range(3):
        await pass_time(hass, freezer, 3)
    assert len(account.readings) == 5 + 4
    while dt_util.utcnow().timestamp() < off + 70:
        await pass_time(hass, freezer, 5)
    assert of(account, DOOR)[1:] == [(1.0, on)]


async def test_one_that_is_renamed_meanwhile_gives_its_state_under_the_new_name(
    hass: HomeAssistant, account: Account, shut, freezer, monkeypatch
) -> None:
    nothing = AsyncMock(return_value=None)
    monkeypatch.setattr("custom_components.tag_historian.history.async_last_recorded", nothing)
    new = "binary_sensor.garden_door"
    er.async_get(hass).async_get_or_create(
        "binary_sensor", "test", "door", suggested_object_id="back_door"
    )
    entry, _ = await shut()
    entry.runtime_data.client.async_get_tag_index.return_value = {DOOR: DOOR}
    er.async_get(hass).async_update_entity(DOOR, new_entity_id=new)
    hass.states.async_remove(DOOR)
    at = int(stood(hass, new, "off", timedelta(seconds=30)))
    await pass_time(hass, freezer, 5)
    assert set(entry.options[CONF_ENTITIES]) == {new, POWER}

    account.before = None
    for _ in range(8):
        await pass_time(hass, freezer, 900)
    assert of(account, DOOR)[1:] == [(0.0, at)]


@pytest.mark.parametrize("in_time", [True, False])
async def test_a_stop_while_the_first_batch_is_on_its_way_neither_doubles_nor_loses_it(
    hass: HomeAssistant, account: Account, shut, freezer, monkeypatch, in_time: bool
) -> None:
    """The answer to that batch is what says that there is room. It comes while all is being put away."""
    if not in_time:
        monkeypatch.setattr(forwarder_module, "INFLIGHT_WAIT_SECONDS", -1)
    entry, at = await shut()
    answers = asyncio.Event()

    async def slowly(_body: str) -> None:
        await answers.wait()

    account.before = slowly
    freezer.tick(timedelta(seconds=3600))
    async_fire_time_changed(hass, dt_util.utcnow())
    await spin(20)
    stop = hass.async_create_task(hass.config_entries.async_unload(entry.entry_id))
    await spin(20)
    if in_time:
        answers.set()
    await stop
    answers.set()
    account.before = None
    await hass.async_block_till_done(wait_background_tasks=True)

    freezer.tick(timedelta(seconds=60))
    assert await hass.config_entries.async_setup(entry.entry_id)
    for value in ("20", "21"):
        hass.states.async_set(POWER, value)
        for _ in range(4):
            await pass_time(hass, freezer, 40)
    assert of(account, DOOR)[1:] == [(0.0, at)]
    assert [value for value, _ in of(account, POWER)][-6:] == [13.0, 14.0, 15.0, 16.0, 20.0, 21.0]


@pytest.mark.parametrize("keeps", ["it is recorded", "it is left out", "there is no recorder"])
async def test_nor_by_an_outage_whatever_the_recorder_leaves_out(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch, keeps: str
) -> None:
    """What the full buffer lets go of is read back. Of one that is not recorded there is nothing to read."""
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
    if keeps == "there is no recorder":
        monkeypatch.setattr(forwarder_module.history, "recorder_ready", lambda _hass: False)
    freezer.move_to(T0)
    stood(hass, DOOR, "on", timedelta(minutes=5))
    stood(hass, POWER, 10, timedelta(minutes=1))
    await chosen(DOOR, POWER, min_interval=0)
    await pass_time(hass, freezer, 5)
    account.down = True
    freezer.tick(timedelta(seconds=20))
    hass.states.async_set(DOOR, "off")
    at = int(dt_util.utcnow().timestamp())
    if keeps == "it is recorded":
        recorder.record(DOOR, "off", dt_util.utcnow())
    for value in range(11, 18):
        await put(hass, recorder, freezer, POWER, value)

    account.down = False
    for _ in range(30):
        await pass_time(hass, freezer, 5)
    assert of(account, DOOR)[1:] == [(0.0, at)]
    if keeps != "there is no recorder":
        assert [value for value, _ in of(account, POWER)] == [float(value) for value in range(10, 18)]


async def test_one_that_pushes_out_its_own_older_one_is_not_read_back_as_well(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch
) -> None:
    """The older one is read back, up to where what is held begins. The newer one is held: it is on its way there."""
    freezer.move_to(T0)
    level, *others = [f"sensor.level_{number}" for number in range(4)]
    for entity_id in [level, *others]:
        stood(hass, entity_id, 1, timedelta(minutes=5))
    entry = await chosen(level, *others, min_interval=60)
    await pass_time(hass, freezer, 70)
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
    account.down = True
    await put(hass, recorder, freezer, level, 2, 5)
    await put(hass, recorder, freezer, level, 3, 5)  # held back until its minute is up
    for entity_id in others:
        await put(hass, recorder, freezer, entity_id, 2, 5)
    assert entry.runtime_data.forwarder.stats.dropped_overflow == 0
    await drain(hass, freezer, 2)
    assert entry.runtime_data.forwarder.stats.dropped_overflow == 1, "its own, the oldest"

    account.down = False
    await drain(hass, freezer, 60)
    assert [value for value, _ in of(account, level)] == [1.0, 2.0, 3.0]


async def test_one_that_is_read_back_ends_on_the_state_it_is_in_by_itself(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch, hass_storage
) -> None:
    """Read in parts, as there is room. Between two of them nothing of it is held, and it is not done."""
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
    monkeypatch.setattr(forwarder_module, "BACKFILL_BATCH_SIZE", 2)
    freezer.move_to(T0)
    stood(hass, DOOR, "on", timedelta(minutes=5))
    stood(hass, POWER, 10, timedelta(minutes=1))
    entry = await chosen(DOOR, POWER, min_interval=0)
    await pass_time(hass, freezer, 5)
    account.down = True
    for value in ("off", "on", "off", "on", "off"):
        await put(hass, recorder, freezer, DOOR, value)
    for value in range(11, 16):
        await put(hass, recorder, freezer, POWER, value)

    await drain(hass, freezer, 10)
    disk = copy.deepcopy(hass_storage[FILE])
    assert await hass.config_entries.async_unload(entry.entry_id)
    hass_storage[FILE] = disk  # a crash: there is room in the buffer, for it is empty
    account.down = False
    assert await hass.config_entries.async_setup(entry.entry_id)
    await drain(hass, freezer, 30)
    assert [value for value, _ in of(account, DOOR)] == [1.0, 0.0, 1.0, 0.0, 1.0, 0.0]
    assert [value for value, _ in of(account, POWER)] == [float(value) for value in range(10, 16)]


async def test_one_given_up_while_an_older_one_is_on_its_way_is_made_up_for_all_the_same(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch
) -> None:
    """The answer to the older one says nothing of the newer."""
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
    freezer.move_to(T0)
    stood(hass, DOOR, "on", timedelta(minutes=5))
    stood(hass, POWER, 10, timedelta(minutes=1))
    await chosen(DOOR, POWER, min_interval=0)
    await pass_time(hass, freezer, 5)
    closed(account, SPENT)
    await put(hass, recorder, freezer, DOOR, "off")
    shut_at = int(dt_util.utcnow().timestamp())
    await pass_time(hass, freezer, 5)

    answers = asyncio.Event()

    async def slowly(_body: str) -> None:
        await answers.wait()

    account.before = slowly
    freezer.tick(timedelta(seconds=3600))
    async_fire_time_changed(hass, dt_util.utcnow())
    await spin(20)
    await put(hass, recorder, freezer, DOOR, "on", 1)
    open_at = int(dt_util.utcnow().timestamp())
    for value in range(11, 15):
        await put(hass, recorder, freezer, POWER, value, 1)
    answers.set()
    account.before = None
    for _ in range(10):
        await pass_time(hass, freezer, 5)
    assert of(account, DOOR)[1:] == [(0.0, shut_at), (1.0, open_at)]


async def test_with_the_clock_put_back_meanwhile_it_is_made_up_for_once(
    hass: HomeAssistant, account: Account, shut, freezer
) -> None:
    """The newer one is stamped before the one given up. It must not go with every batch for that."""
    entry, _ = await shut()
    freezer.move_to(dt_util.utcnow() - timedelta(hours=2))
    hass.states.async_set(DOOR, "on")
    at = int(dt_util.utcnow().timestamp())
    await hass.async_block_till_done()
    account.before = None
    entry.runtime_data.forwarder.async_quota_read(STUB_QUOTA)
    for value in range(20, 26):
        await pass_time(hass, freezer, 5)
        hass.states.async_set(POWER, str(value))
    await pass_time(hass, freezer, 5)
    assert of(account, DOOR)[1:] == [(1.0, at)]


async def test_one_no_longer_chosen_is_not_sent_for_it(
    hass: HomeAssistant, account: Account, shut, freezer
) -> None:
    entry, _ = await shut()
    hass.config_entries.async_update_entry(entry, options={**entry.options, CONF_ENTITIES: [POWER]})
    account.before = None
    for _ in range(8):
        await pass_time(hass, freezer, 900)
    assert len(of(account, POWER)) == 5
    assert len(of(account, DOOR)) == 1


async def test_one_that_is_away_then_says_so_itself_when_it_is_back(
    hass: HomeAssistant, account: Account, shut, freezer
) -> None:
    await shut()
    hass.states.async_set(DOOR, "unavailable")
    account.before = None
    for _ in range(5):
        await pass_time(hass, freezer, 900)
    assert [value for value, _ in of(account, DOOR)] == [1.0], "there is no state to send"
    hass.states.async_set(DOOR, "off")
    for value in ("20", "21"):
        hass.states.async_set(POWER, value)
        await pass_time(hass, freezer, 20)
    assert [value for value, _ in of(account, DOOR)] == [1.0, 0.0]


async def test_what_is_refused_of_it_is_not_sent_over_and_over(
    hass: HomeAssistant, account: Account, shut, freezer
) -> None:
    """A batch taken in part is a batch taken, and would ask for it again. Now and then it does, no more."""
    await shut()
    tried: list[str] = []

    async def not_the_door(body: str) -> WriteResult | None:
        if "entity_id=back_door" not in body:
            return None
        tried.append(body)
        return WriteResult(WriteOutcome.PARTIAL_REFUSED, message="ahead", refused_ahead=1)

    account.before = not_the_door
    for _ in range(5):
        await pass_time(hass, freezer, 900)
    for value in range(20, 80):
        hass.states.async_set(POWER, str(value))
        await hass.async_block_till_done()
        await pass_time(hass, freezer, 20)
    assert 4 < len(tried) <= 2 + 5700 / 600, "twice at first, and then every ten minutes at most"


async def test_the_full_buffer_lets_go_of_nothing_for_it(
    hass: HomeAssistant, account: Account, chosen, recorder, freezer, monkeypatch
) -> None:
    """They come in as there is room, in the pace the held ones go."""
    monkeypatch.setattr(forwarder_module, "MAX_POINTS_PER_REQUEST", 1)
    freezer.move_to(T0)
    still = [f"sensor.valve_{number}" for number in range(6)]
    for entity_id in still:
        stood(hass, entity_id, 1, timedelta(minutes=5))
    stood(hass, POWER, 10, timedelta(minutes=1))
    entry = await chosen(*still, POWER, min_interval=0)
    for _ in range(12):
        await pass_time(hass, freezer, 5)
    assert len(account.readings) == 7
    monkeypatch.setattr(forwarder_module, "MAX_QUEUE_LENGTH", 4)
    closed(account, SPENT)
    for entity_id in still:
        await put(hass, recorder, freezer, entity_id, 2)
        await pass_time(hass, freezer, 2)
    for value in range(11, 15):
        await put(hass, recorder, freezer, POWER, value)
    stats = entry.runtime_data.forwarder.stats
    assert stats.dropped_overflow == 6

    account.before = None
    for _ in range(4):
        await pass_time(hass, freezer, 900)
    for _ in range(30):
        await pass_time(hass, freezer, 5)
    assert stats.dropped_overflow == 6
    assert [value for value, _ in of(account, POWER)] == [10.0, 11.0, 12.0, 13.0, 14.0]
    assert [account.shown(entity_id) for entity_id in still] == [2.0] * 6
    assert len(account.readings) == 7 + 4 + 6


@pytest.mark.parametrize("from_the_start", [True, False])
async def test_an_account_that_was_refused_has_everything_as_it_is_once_it_is_not(
    hass: HomeAssistant, account: Account, chosen, freezer, from_the_start: bool
) -> None:
    """An address that is not confirmed: what is sent meanwhile is not kept, and not read back."""
    freezer.move_to(T0)
    shut_at = int(stood(hass, DOOR, "off", timedelta(hours=5)))
    product_at = int(stood(hass, PRODUCT, 33, timedelta(days=3)))
    stood(hass, POWER, 10, timedelta(minutes=1))
    if from_the_start:
        closed(account, FORBIDDEN)
    await chosen(DOOR, PRODUCT, POWER, min_interval=0)
    await pass_time(hass, freezer, 5)
    if not from_the_start:
        assert len(account.readings) == 3
        closed(account, FORBIDDEN)
        hass.states.async_set(DOOR, "on")
        hass.states.async_set(PRODUCT, "34")
        await hass.async_block_till_done()
        shut_at = product_at = int(dt_util.utcnow().timestamp())
        await pass_time(hass, freezer, 5)
    before = len(account.readings)

    account.before = None
    await pass_time(hass, freezer, 60)
    assert len(account.readings) == before, "nobody has said that it is open again"
    hass.states.async_set(POWER, "11")
    for _ in range(3):
        await pass_time(hass, freezer, 5)
    door, product = (0.0, 33.0) if from_the_start else (1.0, 34.0)
    assert of(account, DOOR)[-1] == (door, shut_at)
    assert of(account, PRODUCT)[-1] == (product, product_at)
    assert len(account.readings) == before + 3
