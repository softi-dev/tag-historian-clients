"""A device replaced in Home Assistant: noticed, offered, and nothing done unasked.

THE GAP. A new meter, plug or sensor gets new entity ids, and a tag is named
after its entity's id. The old device's years stayed under one tag and the new
device's readings went under another - or nowhere, until somebody thought to
select the new entity. Tag Historian could join the two all along (rename or
merge on its Tags page); nothing in Home Assistant said so at the moment it
mattered.

These drive the real registries: an entity removed with ``async_remove``, one
made unavailable by its state, and the clock moved with ``freezer`` - the
registry stamps each new entity with the time it was created, which is what
tells a successor from a neighbour.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from unittest.mock import patch

import pytest
from homeassistant.const import STATE_UNAVAILABLE
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.helpers import area_registry as ar
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import issue_registry as ir
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian.api import (
    LineageOutcome,
    LineageResult,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import (
    CONF_API_KEY,
    CONF_ENTITIES,
    CONF_HOST,
    CONF_MIN_INTERVAL,
    CONF_SEND_AS,
    DOMAIN,
    ISSUE_ENTITY_RENAMED,
    ISSUE_ENTITY_REPLACED,
    REPLACE_DEVICE_URL,
    REPLACEMENT_FIRST_SCAN_SECONDS,
    REPLACEMENT_MAX_OVERLAP_HOURS,
    REPLACEMENT_UNAVAILABLE_HOURS,
    STORAGE_KEY_REPLACEMENTS,
)
from custom_components.tag_historian.repairs import async_create_fix_flow
from custom_components.tag_historian.replacements import (
    _WATCHES,
    EntityReplacedRepairFlow,
    ReplacementWatch,
    replaced_issue_id,
)

from .conftest import TRANSLATIONS_DIR, make_client

CLIENT_PATHS = (
    "custom_components.tag_historian.TagHistorianClient",
    "custom_components.tag_historian.renames.TagHistorianClient",
)

ENGLISH = json.loads((TRANSLATIONS_DIR / "en.json").read_text(encoding="utf-8"))
LANGUAGES = ("en", "sv", "de", "es", "fr", "pt", "pt-BR")


def make_entry(hass: HomeAssistant, entities: list[str]) -> MockConfigEntry:
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={CONF_HOST: "api.taghistorian.com", CONF_API_KEY: "not-a-real-key"},
        options={CONF_ENTITIES: entities, CONF_MIN_INTERVAL: 0},
        unique_id="11111111-2222-3333-4444-555555555555",
    )
    entry.add_to_hass(hass)
    return entry


def area(hass: HomeAssistant, name: str) -> str:
    return ar.async_get(hass).async_get_or_create(name).id


def register(
    hass: HomeAssistant,
    object_id: str,
    *,
    in_area: str | None = "Hall",
    device_class: str = "energy",
    unit: str = "kWh",
    state_class: str = "total_increasing",
    device_name: str | None = None,
    value: str | None = "100",
) -> str:
    """An entity as an integration would have created it, reporting ``value``."""
    device_id = None
    if device_name is not None:
        owner = MockConfigEntry(domain="test")
        owner.add_to_hass(hass)
        device_id = (
            dr.async_get(hass)
            .async_get_or_create(
                config_entry_id=owner.entry_id,
                identifiers={("test", f"device-{object_id}")},
                name=device_name,
            )
            .id
        )
    registry = er.async_get(hass)
    entity_id = registry.async_get_or_create(
        "sensor",
        "test",
        f"unique-{object_id}",
        suggested_object_id=object_id,
        original_device_class=device_class,
        unit_of_measurement=unit,
        capabilities={"state_class": state_class},
        device_id=device_id,
    ).entity_id
    if in_area is not None and device_id is not None:
        # Where an entity of a device is, is where its device is.
        dr.async_get(hass).async_update_device(device_id, area_id=area(hass, in_area))
    elif in_area is not None:
        registry.async_update_entity(entity_id, area_id=area(hass, in_area))
    if value is not None:
        hass.states.async_set(entity_id, value)
    return entity_id


def remove(hass: HomeAssistant, entity_id: str) -> None:
    """What deleting a device does to each of its entities."""
    er.async_get(hass).async_remove(entity_id)
    hass.states.async_remove(entity_id)


def watch(hass: HomeAssistant, entry: MockConfigEntry) -> ReplacementWatch:
    return hass.data[_WATCHES][entry.entry_id]


def cards(hass: HomeAssistant) -> list[ir.IssueEntry]:
    return [
        issue
        for issue in ir.async_get(hass).issues.values()
        if issue.domain == DOMAIN and issue.translation_key == ISSUE_ENTITY_REPLACED
    ]


def card(hass: HomeAssistant, entry: MockConfigEntry, old: str, new: str) -> ir.IssueEntry | None:
    return ir.async_get(hass).async_get_issue(DOMAIN, replaced_issue_id(entry, old, new))


async def fix_flow(hass: HomeAssistant, issue: ir.IssueEntry) -> EntityReplacedRepairFlow:
    flow = await async_create_fix_flow(hass, issue.issue_id, issue.data)
    assert isinstance(flow, EntityReplacedRepairFlow)
    flow.hass = hass
    return flow


@pytest.fixture
def client():
    stub = make_client(tags={"sensor.old_meter"})
    stub.async_write.return_value = WriteResult(WriteOutcome.OK)
    return stub


@pytest.fixture
async def loaded(hass: HomeAssistant, client):
    """Set an entry up with the stub client, and unload it afterwards."""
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


async def replaced(hass: HomeAssistant, loaded, freezer, **new_kwargs) -> tuple[MockConfigEntry, str, str]:
    """An old meter the entry sends, removed, and a new one fitted an hour later."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()  # what it is, kept while it is there

    remove(hass, old)
    freezer.tick(timedelta(hours=1))
    new = register(hass, "new_meter", **new_kwargs)
    return entry, old, new


# --------------------------------------------------------------------------
# Noticed
# --------------------------------------------------------------------------


async def test_a_removed_entity_and_its_successor_get_one_card_and_nothing_is_done(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    entry, old, new = await replaced(hass, loaded, freezer)

    assert await watch(hass, entry).async_scan() == [(old, new)]
    assert await watch(hass, entry).async_scan() == [(old, new)], "asked again, the same card"

    (issue,) = cards(hass)
    assert issue.issue_id == replaced_issue_id(entry, old, new)
    assert issue.is_fixable and issue.is_persistent
    assert issue.learn_more_url == REPLACE_DEVICE_URL
    assert issue.data == {"entry_id": entry.entry_id, "old": old, "new": new, "meter": "yes"}

    # Never without being asked: nothing sent to Tag Historian, nothing selected.
    client.async_rename_tag.assert_not_awaited()
    client.async_merge_tags.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [old]


async def test_the_card_comes_by_itself_a_while_after_setup(
    hass: HomeAssistant, loaded, freezer
) -> None:
    """Nothing calls the scan here but the clock: the entry's own timers."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))

    freezer.tick(timedelta(seconds=REPLACEMENT_FIRST_SCAN_SECONDS + 1))
    async_fire_time_changed(hass, dt_util.utcnow())
    await hass.async_block_till_done(wait_background_tasks=True)
    assert cards(hass) == []

    remove(hass, old)
    new = register(hass, "new_meter")
    freezer.tick(timedelta(hours=1))
    async_fire_time_changed(hass, dt_util.utcnow())
    await hass.async_block_till_done(wait_background_tasks=True)

    assert card(hass, entry, old, new) is not None


async def test_an_unavailable_entity_is_given_time_to_come_back(
    hass: HomeAssistant, loaded, freezer
) -> None:
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()

    hass.states.async_set(old, STATE_UNAVAILABLE)
    new = register(hass, "new_meter")
    freezer.tick(timedelta(hours=REPLACEMENT_UNAVAILABLE_HOURS - 1))
    assert await watch(hass, entry).async_scan() == [], "a plug pulled for the evening"

    freezer.tick(timedelta(hours=2))
    assert await watch(hass, entry).async_scan() == [(old, new)]


async def test_when_it_went_away_is_kept_across_a_restart(
    hass: HomeAssistant, loaded, freezer
) -> None:
    """A restart makes every unavailable state new; the hours already waited still count."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    hass.states.async_set(old, STATE_UNAVAILABLE)
    await watch(hass, entry).async_scan()
    new = register(hass, "new_meter")

    freezer.tick(timedelta(hours=REPLACEMENT_UNAVAILABLE_HOURS + 1))
    hass.states.async_set(old, STATE_UNAVAILABLE, force_update=True)  # its state, as new
    await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()

    assert await watch(hass, entry).async_scan() == [(old, new)]


# --------------------------------------------------------------------------
# Not taken for a replacement
# --------------------------------------------------------------------------


async def test_two_sensors_side_by_side_in_one_area_are_two_sensors(
    hass: HomeAssistant, loaded, freezer
) -> None:
    """The same kind, the same area - and both there for weeks. One going quiet is not a swap."""
    one = register(hass, "hall_meter")
    register(hass, "hall_meter_two")
    entry = await loaded(make_entry(hass, [one]))
    await watch(hass, entry).async_scan()

    freezer.tick(timedelta(days=30))
    hass.states.async_set(one, STATE_UNAVAILABLE)
    freezer.tick(timedelta(days=2))
    assert await watch(hass, entry).async_scan() == []

    remove(hass, one)
    assert await watch(hass, entry).async_scan() == []
    assert cards(hass) == []


async def test_a_new_one_fitted_a_day_before_the_old_one_went_is_still_its_successor(
    hass: HomeAssistant, loaded, freezer
) -> None:
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()

    freezer.tick(timedelta(days=30))
    new = register(hass, "new_meter")
    freezer.tick(timedelta(hours=REPLACEMENT_MAX_OVERLAP_HOURS - 1))
    remove(hass, old)

    assert await watch(hass, entry).async_scan() == [(old, new)]


@pytest.mark.parametrize(
    "different",
    [
        {"device_class": "power", "unit": "W", "state_class": "measurement"},
        {"unit": "Wh"},
        {"state_class": "total"},
        {"in_area": "Garage"},
        {"in_area": None},
        {"value": None},  # in the registry, but has never reported
        {"value": STATE_UNAVAILABLE},
    ],
)
async def test_another_kind_another_place_or_nothing_reported_is_no_successor(
    hass: HomeAssistant, loaded, freezer, different
) -> None:
    entry, _old, _new = await replaced(hass, loaded, freezer, **different)

    assert await watch(hass, entry).async_scan() == []
    assert cards(hass) == []


async def test_an_entity_without_a_device_class_is_never_offered(
    hass: HomeAssistant, loaded, freezer
) -> None:
    """Two entities with no device class have nothing in common to be matched on; the README says so."""
    entry, _old, _new = await replaced(hass, loaded, freezer, device_class=None)
    old = register(hass, "old_helper", device_class=None)
    hass.config_entries.async_update_entry(entry, options={**entry.options, CONF_ENTITIES: [old]})
    await hass.async_block_till_done()
    await watch(hass, entry).async_scan()
    remove(hass, old)
    freezer.tick(timedelta(hours=1))
    register(hass, "new_helper", device_class=None)

    assert await watch(hass, entry).async_scan() == []
    assert cards(hass) == []
    readme = (TRANSLATIONS_DIR.parents[2] / "README.md").read_text(encoding="utf-8")
    section = " ".join(readme.split("## When you replace a device")[1].split("\n## ")[0].split())
    assert "an entity that has none is never offered" in section
    assert "for an entity without a device class" in section


async def test_a_device_of_the_same_name_is_a_successor_in_any_area(
    hass: HomeAssistant, loaded, freezer
) -> None:
    old = register(hass, "old_meter", in_area=None, device_name="Heat pump meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()

    remove(hass, old)
    freezer.tick(timedelta(hours=1))
    new = register(hass, "new_meter", in_area="Garage", device_name="heat pump meter")

    assert await watch(hass, entry).async_scan() == [(old, new)]


async def test_two_possible_successors_are_not_guessed_between(
    hass: HomeAssistant, loaded, freezer
) -> None:
    entry, _old, _new = await replaced(hass, loaded, freezer)
    register(hass, "another_new_meter")

    assert await watch(hass, entry).async_scan() == []
    assert cards(hass) == []


async def test_the_device_of_the_same_name_is_chosen_before_a_neighbour(
    hass: HomeAssistant, loaded, freezer
) -> None:
    old = register(hass, "old_meter", device_name="Heat pump meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()

    remove(hass, old)
    freezer.tick(timedelta(hours=1))
    new = register(hass, "new_meter", device_name="Heat pump meter")
    register(hass, "neighbour_meter", device_name="Car charger")

    assert await watch(hass, entry).async_scan() == [(old, new)]


async def test_one_successor_for_two_old_entities_is_offered_to_neither(
    hass: HomeAssistant, loaded, freezer
) -> None:
    one, two = register(hass, "old_meter"), register(hass, "older_meter")
    entry = await loaded(make_entry(hass, [one, two]))
    await watch(hass, entry).async_scan()

    remove(hass, one)
    remove(hass, two)
    freezer.tick(timedelta(hours=1))
    register(hass, "new_meter")

    assert await watch(hass, entry).async_scan() == []


async def test_a_renamed_entity_is_a_rename_not_a_replacement(
    hass: HomeAssistant, loaded, freezer
) -> None:
    """The rename has its own card (renames.py), and the old id is nobody's by then."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()

    er.async_get(hass).async_update_entity(old, new_entity_id="sensor.new_meter")
    hass.states.async_remove(old)
    hass.states.async_set("sensor.new_meter", "101")
    await hass.async_block_till_done(wait_background_tasks=True)
    await hass.async_block_till_done(wait_background_tasks=True)
    freezer.tick(timedelta(days=1))

    assert await watch(hass, entry).async_scan() == []
    assert cards(hass) == []
    assert entry.options[CONF_ENTITIES] == ["sensor.new_meter"]
    assert [
        issue.translation_key for issue in ir.async_get(hass).issues.values() if issue.domain == DOMAIN
    ] == [ISSUE_ENTITY_RENAMED]


async def test_an_id_given_to_a_new_entity_is_alive_and_nothing_to_join(
    hass: HomeAssistant, loaded, freezer
) -> None:
    """The workaround from Home Assistant's forum: remove the old, give the new one its id."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()

    remove(hass, old)
    freezer.tick(timedelta(hours=1))
    new = register(hass, "new_meter")
    er.async_get(hass).async_update_entity(new, new_entity_id=old)
    hass.states.async_remove(new)
    hass.states.async_set(old, "3")

    assert await watch(hass, entry).async_scan() == []
    assert cards(hass) == []


async def test_an_old_entity_that_reports_again_takes_its_card_with_it(
    hass: HomeAssistant, loaded, freezer
) -> None:
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    hass.states.async_set(old, STATE_UNAVAILABLE)
    await watch(hass, entry).async_scan()
    register(hass, "new_meter")
    freezer.tick(timedelta(hours=REPLACEMENT_UNAVAILABLE_HOURS + 1))
    await watch(hass, entry).async_scan()
    assert len(cards(hass)) == 1

    hass.states.async_set(old, "100.5")
    assert await watch(hass, entry).async_scan() == []
    assert cards(hass) == []


# --------------------------------------------------------------------------
# Answered: ignored, "No", "Yes"
# --------------------------------------------------------------------------


async def test_an_ignored_card_stays_ignored(hass: HomeAssistant, loaded, freezer) -> None:
    """Home Assistant keeps a dismissal with the issue; deleting the issue would forget it."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    hass.states.async_set(old, STATE_UNAVAILABLE)
    await watch(hass, entry).async_scan()
    new = register(hass, "new_meter")
    freezer.tick(timedelta(hours=REPLACEMENT_UNAVAILABLE_HOURS + 1))
    await watch(hass, entry).async_scan()

    ir.async_ignore_issue(hass, DOMAIN, replaced_issue_id(entry, old, new), True)
    assert card(hass, entry, old, new).dismissed_version is not None

    await watch(hass, entry).async_scan()
    assert card(hass, entry, old, new).dismissed_version is not None, "raised again, still ignored"

    # The pair stops being one, and is one again: a card deleted in between
    # would come back as new.
    hass.states.async_set(old, "100.5")
    await watch(hass, entry).async_scan()
    hass.states.async_set(old, STATE_UNAVAILABLE)
    freezer.tick(timedelta(hours=REPLACEMENT_UNAVAILABLE_HOURS + 1))
    await watch(hass, entry).async_scan()
    await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    await watch(hass, entry).async_scan()

    (issue,) = cards(hass)
    assert issue.dismissed_version is not None


async def test_two_devices_is_an_answer_that_is_remembered(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()

    flow = await fix_flow(hass, card(hass, entry, old, new))
    menu = await flow.async_step_init()
    assert menu["type"] is FlowResultType.MENU
    assert menu["menu_options"] == ["keep_years", "not_replaced"]
    result = await flow.async_step_not_replaced()
    assert result["type"] is FlowResultType.CREATE_ENTRY

    client.async_rename_tag.assert_not_awaited()
    client.async_merge_tags.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [old]

    # What Home Assistant does when a fix flow ends.
    ir.async_delete_issue(hass, DOMAIN, replaced_issue_id(entry, old, new))
    assert await watch(hass, entry).async_scan() == []
    await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert await watch(hass, entry).async_scan() == [], "after a reload too: it is saved"
    assert cards(hass) == []


async def test_yes_renames_the_tag_then_sends_the_new_entity_in_its_place(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    """The new entity was never sent: the old tag takes its name, and no second tag is made."""
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()

    flow = await fix_flow(hass, card(hass, entry, old, new))
    result = await flow.async_step_keep_years()
    await hass.async_block_till_done(wait_background_tasks=True)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    client.async_rename_tag.assert_awaited_once_with("sensor.old_meter", "sensor.new_meter")
    client.async_merge_tags.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [new]
    assert entry.options[CONF_SEND_AS] == {}

    # And the reloaded entry sends the new entity, under its own name.
    client.async_write.reset_mock()
    hass.states.async_set(new, "104")
    await hass.async_block_till_done()
    freezer.tick(timedelta(seconds=2))
    async_fire_time_changed(hass, dt_util.utcnow())
    await hass.async_block_till_done()
    sent = "\n".join(call.args[0] for call in client.async_write.await_args_list)
    assert "entity_id=new_meter value=104" in sent

    assert await watch(hass, entry).async_scan() == []
    assert cards(hass) == [], "the old entity is no longer sent, so there is no pair"


async def test_yes_merges_when_the_new_entity_is_a_tag_already(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    client.async_rename_tag.return_value = LineageResult(
        LineageOutcome.TARGET_EXISTS, "A tag named 'sensor.new_meter' already exists."
    )
    old = register(hass, "old_meter")
    other = register(hass, "outdoor", device_class="temperature", unit="°C", state_class="measurement")
    entry = await loaded(make_entry(hass, [old, other]))
    await watch(hass, entry).async_scan()
    remove(hass, old)
    freezer.tick(timedelta(hours=1))
    new = register(hass, "new_meter")
    # Selected by hand already, so it has a tag of its own.
    hass.config_entries.async_update_entry(
        entry, options={**entry.options, CONF_ENTITIES: [old, other, new]}
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    await watch(hass, entry).async_scan()

    flow = await fix_flow(hass, card(hass, entry, old, new))
    result = await flow.async_step_keep_years()
    await hass.async_block_till_done(wait_background_tasks=True)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    client.async_merge_tags.assert_awaited_once_with("sensor.old_meter", "sensor.new_meter")
    assert entry.options[CONF_ENTITIES] == [new, other], "once, and the old one no longer"


async def test_an_old_entity_that_never_stored_anything_is_simply_succeeded(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    client.async_rename_tag.return_value = LineageResult(LineageOutcome.NOT_FOUND, "No such tag.")
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()

    flow = await fix_flow(hass, card(hass, entry, old, new))
    result = await flow.async_step_keep_years()
    await hass.async_block_till_done(wait_background_tasks=True)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_ENTITIES] == [new]


@pytest.mark.parametrize(
    ("answer", "reason"),
    [
        (LineageResult(LineageOutcome.UNAVAILABLE, "no answer within 10 seconds"), "carry_unavailable"),
        (
            LineageResult(LineageOutcome.REFUSED, "'sensor.old_meter' is a former name of 'sensor.x'."),
            "carry_refused",
        ),
    ],
)
async def test_a_request_that_fails_changes_nothing_and_the_card_stays(
    hass: HomeAssistant, client, loaded, freezer, answer, reason
) -> None:
    client.async_rename_tag.return_value = answer
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()

    flow = await fix_flow(hass, card(hass, entry, old, new))
    result = await flow.async_step_keep_years()
    await hass.async_block_till_done(wait_background_tasks=True)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == reason
    words = ENGLISH["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"][reason]
    assert "nothing was changed" in words
    if reason == "carry_refused":
        assert "former name of 'sensor.x'" in words.format(**result["description_placeholders"])
    assert entry.options[CONF_ENTITIES] == [old], "the selection follows the tag, never the other way"
    assert await watch(hass, entry).async_scan() == [(old, new)]
    assert card(hass, entry, old, new) is not None


async def stale(hass: HomeAssistant, flow: EntityReplacedRepairFlow, step: str) -> None:
    """The card is answered when its pair is no longer one: refused, said so, and removed."""
    result = await getattr(flow, step)()
    await hass.async_block_till_done(wait_background_tasks=True)
    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "no_longer_applies"
    words = ENGLISH["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"]["no_longer_applies"]
    assert "nothing was changed" in words
    said = words.format(**result["description_placeholders"])
    assert flow._old in said and flow._new in said


@pytest.mark.parametrize("step", ["async_step_init", "async_step_keep_years"])
async def test_yes_is_refused_when_the_old_entity_reports_again_before_the_next_scan(
    hass: HomeAssistant, client, loaded, freezer, step
) -> None:
    """The card is up to a quarter of an hour behind: the answer looks again, not the card."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    hass.states.async_set(old, STATE_UNAVAILABLE)
    await watch(hass, entry).async_scan()
    new = register(hass, "new_meter")
    freezer.tick(timedelta(hours=REPLACEMENT_UNAVAILABLE_HOURS + 1))
    await watch(hass, entry).async_scan()
    flow = await fix_flow(hass, card(hass, entry, old, new))

    hass.states.async_set(old, "100.5")  # back, and no scan since
    await stale(hass, flow, step)

    client.async_rename_tag.assert_not_awaited()
    client.async_merge_tags.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [old], "a working entity is never dropped"
    assert card(hass, entry, old, new) is None


async def test_an_ignored_card_opened_months_later_does_nothing_to_a_living_entity(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    """An ignored card is kept for as long as it is ignored; what it says may be long untrue."""
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    hass.states.async_set(old, STATE_UNAVAILABLE)
    await watch(hass, entry).async_scan()
    new = register(hass, "new_meter")
    freezer.tick(timedelta(hours=REPLACEMENT_UNAVAILABLE_HOURS + 1))
    await watch(hass, entry).async_scan()
    ir.async_ignore_issue(hass, DOMAIN, replaced_issue_id(entry, old, new), True)

    hass.states.async_set(old, "100.5")
    for _ in range(5):
        freezer.tick(timedelta(days=30))
        assert await watch(hass, entry).async_scan() == []
    issue = card(hass, entry, old, new)
    assert issue is not None and issue.dismissed_version is not None

    # Refused, and said so - and the card left as the scans left it: ignored.
    # Removed here, the dismissal went with it (see the test of that below).
    for step in ("async_step_init", "async_step_keep_years"):
        flow = await fix_flow(hass, issue)
        result = await getattr(flow, step)()
        await hass.async_block_till_done(wait_background_tasks=True)
        assert result["type"] is FlowResultType.ABORT
        assert result["reason"] == "not_now_still_ignored"
        words = ENGLISH["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"][result["reason"]]
        assert "nothing was changed" in words and "removed" not in words
        said = words.format(**result["description_placeholders"])
        assert old in said and new in said

    client.async_rename_tag.assert_not_awaited()
    client.async_merge_tags.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [old]
    issue = card(hass, entry, old, new)
    assert issue is not None and issue.dismissed_version is not None


@pytest.mark.parametrize("gone", ["removed", "silent"])
async def test_yes_is_refused_when_the_new_entity_is_no_longer_there(
    hass: HomeAssistant, client, loaded, freezer, gone
) -> None:
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()
    flow = await fix_flow(hass, card(hass, entry, old, new))

    if gone == "removed":
        remove(hass, new)
    else:
        hass.states.async_set(new, STATE_UNAVAILABLE)
    await stale(hass, flow, "async_step_keep_years")

    client.async_rename_tag.assert_not_awaited()
    client.async_merge_tags.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [old], "no entity that is not there is selected"
    assert card(hass, entry, old, new) is None


async def test_a_second_possible_successor_since_the_card_was_raised_is_not_guessed_past(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()
    flow = await fix_flow(hass, card(hass, entry, old, new))

    register(hass, "another_new_meter")
    await stale(hass, flow, "async_step_keep_years")

    client.async_rename_tag.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [old]


async def test_an_ignored_card_goes_when_its_old_entity_is_no_longer_sent(
    hass: HomeAssistant, loaded, freezer
) -> None:
    """Deselected: the pair can never be offered again, so there is no dismissal to keep."""
    entry, old, new = await replaced(hass, loaded, freezer)
    other = register(hass, "other", device_class="temperature", unit="°C", state_class="measurement")
    await watch(hass, entry).async_scan()
    ir.async_ignore_issue(hass, DOMAIN, replaced_issue_id(entry, old, new), True)
    await watch(hass, entry).async_scan()
    assert card(hass, entry, old, new) is not None

    hass.config_entries.async_update_entry(entry, options={**entry.options, CONF_ENTITIES: [other]})
    await hass.async_block_till_done()
    await watch(hass, entry).async_scan()
    assert card(hass, entry, old, new) is None


@pytest.mark.parametrize("language", LANGUAGES)
def test_every_language_says_when_a_card_no_longer_applies(language: str) -> None:
    strings = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
    words = strings["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"]["no_longer_applies"]
    assert "{old}" in words and "{new}" in words


async def test_a_card_answered_after_its_entry_is_unloaded_still_works(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()
    issue = card(hass, entry, old, new)
    await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()

    flow = await fix_flow(hass, issue)
    assert (await flow.async_step_not_replaced())["type"] is FlowResultType.CREATE_ENTRY

    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert await watch(hass, entry).async_scan() == []


async def test_removing_the_entry_takes_its_cards_and_what_it_kept(
    hass: HomeAssistant, loaded, freezer, hass_storage
) -> None:
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()
    key = STORAGE_KEY_REPLACEMENTS.format(entry_id=entry.entry_id)
    assert card(hass, entry, old, new) is not None
    assert key in hass_storage

    await hass.config_entries.async_remove(entry.entry_id)
    await hass.async_block_till_done()

    assert cards(hass) == []
    assert key not in hass_storage


# --------------------------------------------------------------------------
# What the card says
# --------------------------------------------------------------------------


def render(language: str, menu: dict) -> str:
    strings = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
    step = strings["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["step"][menu["step_id"]]
    assert set(step["menu_options"]) == set(menu["menu_options"]), "every choice is labelled"
    parts = [step["title"], step["description"], *step["menu_options"].values()]
    return "\n".join(part.format(**menu["description_placeholders"]) for part in parts)


async def test_the_card_says_what_yes_does_and_what_it_does_not(
    hass: HomeAssistant, loaded, freezer
) -> None:
    """Every claim on it is one the code or Tag Historian makes true.

    Nothing copied and the old name a former name (the API's rename and
    merge); the selection changed by this integration; no reading adjusted;
    nothing changed in Home Assistant; and for a meter, where to record the
    replacement - "Meter replaced at…" is the label in Tag Historian Explorer.
    """
    entry, old, new = await replaced(hass, loaded, freezer)
    await watch(hass, entry).async_scan()
    issue = card(hass, entry, old, new)

    title = ENGLISH["issues"][ISSUE_ENTITY_REPLACED]["title"].format(**issue.translation_placeholders)
    assert title == "Was sensor.old_meter replaced by sensor.new_meter? Keep its years in Tag Historian"

    text = render("en", await (await fix_flow(hass, issue)).async_step_init())
    for claim in (
        "Replaced? Keep its years in Tag Historian",
        "Nothing is copied",
        "former name",
        "undone",
        "sends sensor.new_meter and no longer sensor.old_meter",
        # Held to the code in tests/test_replaced_stretch.py, and to the
        # import's line in the README ("History only").
        "What it has measured since sensor.old_meter went away is read from Home Assistant's recorder",
        "What the recorder no longer holds cannot be added afterwards",
        "older than the first reading Tag Historian received live",
        "No reading is adjusted",
        "Nothing is changed in Home Assistant itself",
        "Energy dashboard stay as they are",
        "not asked about these two again",
        'sensor.new_meter is a meter',
        '"Meter replaced at…"',
    ):
        assert claim in text, claim
    assert "{" not in text, "a placeholder nothing filled"


async def test_only_a_meter_is_told_about_meter_replaced_at(
    hass: HomeAssistant, loaded, freezer
) -> None:
    kind = {"device_class": "temperature", "unit": "°C", "state_class": "measurement"}
    old = register(hass, "old_meter", **kind)
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    remove(hass, old)
    freezer.tick(timedelta(hours=1))
    new = register(hass, "new_meter", **kind)
    await watch(hass, entry).async_scan()
    issue = card(hass, entry, old, new)

    assert issue.data["meter"] == "no"
    text = render("en", await (await fix_flow(hass, issue)).async_step_init())
    assert "Meter replaced at" not in text
    assert "\n\n\n" not in text


# What Tag Historian Explorer calls the field, per language (app/src/lib/i18n
# in the product, read 2026-12-11): the card has to name it as the reader's
# own screen shows it.
_METER_REPLACED_AT = {
    "en": "Meter replaced at…",
    "sv": "Mätaren byttes…",
    "de": "Zählerwechsel am…",
    "es": "Contador cambiado el…",
    "fr": "Compteur changé le…",
    "pt": "Medidor trocado em…",
    "pt-BR": "Medidor trocado em…",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_every_language_names_the_field_as_explorer_shows_it_and_links_nothing(language: str) -> None:
    strings = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
    assert _METER_REPLACED_AT[language] in strings["common"]["replaced_meter_note"]

    card_strings = json.dumps(strings["issues"][ISSUE_ENTITY_REPLACED], ensure_ascii=False)
    for forbidden in ("http://", "https://", "www."):
        # hassfest refuses a URL in a translation string; the card's link is
        # its learn_more_url.
        assert forbidden not in card_strings + strings["common"]["replaced_meter_note"]


def test_the_readme_gives_the_waits_the_code_gives() -> None:
    """ "six hours" and "a day" are sentences in the README; the numbers are const.py's."""
    readme = (TRANSLATIONS_DIR.parents[2] / "README.md").read_text(encoding="utf-8")
    # However the lines are wrapped.
    section = " ".join(readme.split("## When you replace a device")[1].split("\n## ")[0].split())

    assert REPLACEMENT_UNAVAILABLE_HOURS == 6 and "unavailable for six hours" in section
    assert REPLACEMENT_MAX_OVERLAP_HOURS == 24 and "for more than a day" in section
    assert ENGLISH["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["step"]["replaced_choice"]["title"] in section
    assert REPLACE_DEVICE_URL in section


def test_the_undo_is_in_explorer_in_every_language() -> None:
    """One product surface, one name: the card, like the README, says Tag Historian Explorer."""
    for language in LANGUAGES:
        strings = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
        step = strings["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["step"]["replaced_choice"]
        assert "Tag Historian Explorer" in step["description"], language
        assert "dashboard." not in step["description"], language


# --------------------------------------------------------------------------
# Between the card and the answer, and around an entry that is going away
# --------------------------------------------------------------------------


async def test_the_new_entity_renamed_while_tag_historian_is_asked_is_the_one_sent(
    hass: HomeAssistant, freezer
) -> None:
    """The answer takes a round trip, and the new entity is renamed in Home Assistant meanwhile.

    The selection was given the id the card was raised with - an entity that
    no longer existed - and the rename handling had passed the renamed one by,
    because it was not selected when it was renamed: nothing sent, and no card.
    """
    client = make_client(tags={"sensor.old_meter"})
    old = register(hass, "old_meter")
    entry = make_entry(hass, [old])

    async def _rename(old_tag: str, new_tag: str) -> LineageResult:
        er.async_get(hass).async_update_entity(
            "sensor.new_meter", new_entity_id="sensor.grid_meter"
        )
        hass.states.async_remove("sensor.new_meter")
        hass.states.async_set("sensor.grid_meter", "101")
        await asyncio.sleep(0)
        # The tag has the name that was asked for, the old one a former name of it.
        client.async_get_tag_index.return_value = {old_tag: new_tag, new_tag: new_tag}
        return LineageResult(LineageOutcome.DONE)

    with patch(CLIENT_PATHS[0], return_value=client), patch(CLIENT_PATHS[1], return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await watch(hass, entry).async_scan()
        remove(hass, old)
        freezer.tick(timedelta(hours=1))
        new = register(hass, "new_meter")
        assert await watch(hass, entry).async_scan() == [(old, new)]
        client.async_rename_tag.side_effect = _rename
        flow = await fix_flow(hass, card(hass, entry, old, new))
        try:
            result = await flow.async_step_keep_years()
            await hass.async_block_till_done(wait_background_tasks=True)
            assert result["type"] is FlowResultType.CREATE_ENTRY
            selected = entry.options[CONF_ENTITIES]
            assert selected == ["sensor.grid_meter"], "the entity as it is called now"
            assert all(er.async_get(hass).async_get(e) is not None for e in selected)
            # Its tag has the name the card asked for; the rename handling
            # takes it from there, as for any renamed entity.
            assert entry.options[CONF_SEND_AS] == {"sensor.grid_meter": new}
            client.async_rename_tag.assert_awaited_once_with("sensor.old_meter", new)
            renamed = [
                issue
                for issue in ir.async_get(hass).issues.values()
                if issue.domain == DOMAIN and issue.translation_key == ISSUE_ENTITY_RENAMED
            ]
            assert len(renamed) == 1, "and the rename is offered like any other"
        finally:
            await hass.config_entries.async_unload(entry.entry_id)
            await hass.async_block_till_done(wait_background_tasks=True)


async def test_a_dismissed_card_opened_while_the_new_entity_is_away_stays_dismissed(
    hass: HomeAssistant, freezer
) -> None:
    """Opened in a bad moment - the new device's hub restarting - the ignored card is not forgotten.

    The scan keeps a dismissed card whose pair is not one just now; opening it
    deleted it, and the next scan raised it again, not ignored.
    """
    client = make_client(tags={"sensor.old_meter"})
    old = register(hass, "old_meter")
    entry = make_entry(hass, [old])
    with patch(CLIENT_PATHS[0], return_value=client), patch(CLIENT_PATHS[1], return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await watch(hass, entry).async_scan()
        remove(hass, old)
        freezer.tick(timedelta(hours=1))
        new = register(hass, "new_meter")
        assert await watch(hass, entry).async_scan() == [(old, new)]
        ir.async_ignore_issue(hass, DOMAIN, card(hass, entry, old, new).issue_id, True)
        try:
            hass.states.async_set(new, STATE_UNAVAILABLE)
            await watch(hass, entry).async_scan()
            assert card(hass, entry, old, new).dismissed_version is not None, "the scan keeps it"

            flow = await fix_flow(hass, card(hass, entry, old, new))
            result = await flow.async_step_init()
            assert result["type"] is FlowResultType.ABORT
            assert result["reason"] == "not_now_still_ignored", "and the dialog does not say removed"
            assert result["description_placeholders"] == {"old": old, "new": new}
            client.async_rename_tag.assert_not_awaited()
            assert card(hass, entry, old, new).dismissed_version is not None

            hass.states.async_set(new, "101")
            assert await watch(hass, entry).async_scan() == [(old, new)]
            again = card(hass, entry, old, new)
            assert again is not None
            assert again.dismissed_version is not None, "the ignored card is back, not ignored"
        finally:
            await hass.config_entries.async_unload(entry.entry_id)
            await hass.async_block_till_done(wait_background_tasks=True)


async def test_a_card_that_is_not_dismissed_is_still_removed_when_it_no_longer_applies(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    entry, old, new = await replaced(hass, loaded, freezer)
    assert await watch(hass, entry).async_scan() == [(old, new)]
    hass.states.async_set(new, STATE_UNAVAILABLE)

    flow = await fix_flow(hass, card(hass, entry, old, new))
    assert (await flow.async_step_init())["reason"] == "no_longer_applies"
    assert card(hass, entry, old, new) is None


async def test_a_scan_under_way_when_the_account_is_removed_leaves_no_card_and_no_file(
    hass: HomeAssistant, hass_storage, freezer
) -> None:
    """A scan waiting for its save while the entry is removed carried on, for an account that was gone."""
    client = make_client(tags={"sensor.old_meter"})
    old = register(hass, "old_meter")
    entry = make_entry(hass, [old])
    key = STORAGE_KEY_REPLACEMENTS.format(entry_id=entry.entry_id)
    with patch(CLIENT_PATHS[0], return_value=client), patch(CLIENT_PATHS[1], return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        seen = watch(hass, entry)
        await seen.async_scan()
        remove(hass, old)
        freezer.tick(timedelta(hours=1))
        register(hass, "new_meter")

        gate = asyncio.Event()
        real_save = seen._store.async_save

        async def _slow_save(data):
            await gate.wait()
            await real_save(data)

        seen._store.async_save = _slow_save
        scan = hass.async_create_task(seen.async_scan())
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        remover = hass.async_create_task(hass.config_entries.async_remove(entry.entry_id))
        for _ in range(20):
            await asyncio.sleep(0)
        gate.set()
        assert await scan == []
        await remover
        await hass.async_block_till_done(wait_background_tasks=True)

    assert hass.config_entries.async_get_entry(entry.entry_id) is None
    assert cards(hass) == [], "a card for an account that is no longer set up"
    assert key not in hass_storage, "nothing kept for it either"


async def test_a_scan_under_way_when_the_entry_is_reloaded_raises_nothing_of_its_own(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    """The watch that was stopped says nothing more; the one the reload started does."""
    entry, old, new = await replaced(hass, loaded, freezer)
    seen = watch(hass, entry)
    # The scan the clock had due, done with: the one below is the only one under way.
    async_fire_time_changed(hass, dt_util.utcnow())
    await hass.async_block_till_done()
    assert len(cards(hass)) == 1
    ir.async_delete_issue(hass, DOMAIN, replaced_issue_id(entry, old, new))
    seen._data["gone_since"].pop(old)  # so that this scan has something to save
    gate = asyncio.Event()
    real_save = seen._store.async_save

    async def _slow_save(data):
        await gate.wait()
        await real_save(data)

    seen._store.async_save = _slow_save
    scan = hass.async_create_task(seen.async_scan())
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert await hass.config_entries.async_reload(entry.entry_id)
    gate.set()
    assert await scan == []
    assert cards(hass) == []
    assert watch(hass, entry) is not seen
    assert await watch(hass, entry).async_scan() == [(old, new)]


# What each language's Explorer calls the page the undo is on (its menu).
TAGS_PAGE = {
    "en": "under Tags",
    "sv": "under Taggar",
    "de": "unter Tags",
    "es": "en Tags",
    "fr": "sous Tags",
    "pt": "em Tags",
    "pt-BR": "em Tags",
}


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_card_says_where_the_undo_is_in_every_language(language: str) -> None:
    """English said "in Tag Historian Explorer, under Tags"; the other six stopped at Explorer."""
    said = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
    description = said["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["step"]["replaced_choice"][
        "description"
    ]
    assert f"Tag Historian Explorer, {TAGS_PAGE[language]}." in description or (
        language == "de" and "in Tag Historian Explorer unter Tags r" in description
    )


@pytest.mark.parametrize("language", LANGUAGES)
def test_the_dialog_for_an_ignored_card_does_not_say_it_was_removed(language: str) -> None:
    said = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
    aborts = said["issues"][ISSUE_ENTITY_REPLACED]["fix_flow"]["abort"]
    assert "{old}" in aborts["not_now_still_ignored"] and "{new}" in aborts["not_now_still_ignored"]
    assert aborts["not_now_still_ignored"] != aborts["no_longer_applies"]
