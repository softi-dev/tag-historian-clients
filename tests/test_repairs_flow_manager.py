"""Every Repairs card, opened the way the Repairs page opens it.

The other tests of the cards build the flow themselves
(``async_create_fix_flow``) and call its steps as methods. Home Assistant
does not: the Repairs page goes through the repairs flow manager, and the
flow manager refuses to show a form or a menu whose step id has no
``async_step_<id>`` method on the flow - "Handler EntityRenamedRepairFlow
doesn't support step rename_choice". Called as methods the steps all worked,
so the cards with a menu could not be opened at all and no test said so.

So here every kind of fixable card the integration raises is opened through
Home Assistant's ``repairs_flow_manager`` and taken down every branch to its
end: ``async_init`` with the issue, as the Repairs page does, then
``async_configure`` with what the dialog would send. And what each dialog
names - its step, its choices, its refusals - is looked up in every language,
because the frontend finds the words by those ids.
"""

from __future__ import annotations

import ast
import json
import re
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from homeassistant.components.repairs import repairs_flow_manager
from homeassistant.config_entries import ConfigEntryDisabler, ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import issue_registry as ir
from homeassistant.setup import async_setup_component
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_fire_time_changed,
)

from custom_components.tag_historian import repairs
from custom_components.tag_historian.api import (
    LineageOutcome,
    LineageResult,
    WriteOutcome,
    WriteResult,
)
from custom_components.tag_historian.const import (
    CONF_ENTITIES,
    CONF_SEND_AS,
    DOMAIN,
    ISSUE_BRING_YEARS,
    ISSUE_ENTITY_RENAMED,
    ISSUE_TAG_QUOTA,
    REPLACEMENT_FIRST_SCAN_SECONDS,
)
from custom_components.tag_historian.renames import renamed_issue_id
from custom_components.tag_historian.replacements import ISSUE_ENTITY_REPLACED

from . import test_renames as renamed
from . import test_replacements as replaced
from .conftest import TRANSLATIONS_DIR, make_client

COMPONENT = TRANSLATIONS_DIR.parent
LANGUAGES = ("en", "sv", "de", "es", "fr", "pt", "pt-BR")
STRINGS = {
    language: json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))
    for language in LANGUAGES
}
_PLACEHOLDER_RE = re.compile(r"\{([^{}]*)\}")


@pytest.fixture
def client():
    stub = make_client(tags={"sensor.energy_2", "sensor.old_meter"})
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

    with (
        patch(renamed.CLIENT_PATHS[0], return_value=client),
        patch(renamed.CLIENT_PATHS[1], return_value=client),
    ):
        yield _load
        for entry in entries:
            if hass.config_entries.async_get_entry(entry.entry_id) and entry.state.recoverable:
                await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


@pytest.fixture(autouse=True)
async def repairs_page(hass: HomeAssistant) -> None:
    """Home Assistant's own repairs integration: what the Repairs page talks to."""
    assert await async_setup_component(hass, "repairs", {})


async def open_card(hass: HomeAssistant, issue: ir.IssueEntry) -> dict[str, Any]:
    """Press the card on the Repairs page."""
    assert issue.is_fixable
    result = await repairs_flow_manager(hass).async_init(
        DOMAIN, data={"issue_id": issue.issue_id}
    )
    _the_words_are_there(issue, result)
    return result


async def answer(
    hass: HomeAssistant,
    issue: ir.IssueEntry,
    shown: dict[str, Any],
    user_input: dict[str, Any],
) -> dict[str, Any]:
    """Press a choice of a menu, or Submit on a form."""
    result = await repairs_flow_manager(hass).async_configure(
        shown["flow_id"], user_input
    )
    _the_words_are_there(issue, result)
    return result


async def choose(
    hass: HomeAssistant, issue: ir.IssueEntry, menu: dict[str, Any], option: str
) -> dict[str, Any]:
    assert menu["type"] is FlowResultType.MENU
    assert option in menu["menu_options"]
    return await answer(hass, issue, menu, {"next_step_id": option})


def _the_words_are_there(issue: ir.IssueEntry, result: dict[str, Any]) -> None:
    """Each language has the title, the choices and the refusal the dialog asks for by id."""
    if result["type"] is FlowResultType.CREATE_ENTRY:
        return
    given = set(result.get("description_placeholders") or {})
    for language, strings in STRINGS.items():
        card = strings["issues"][issue.translation_key]
        where = f"{language}: issues.{issue.translation_key}.fix_flow"
        if result["type"] is FlowResultType.ABORT:
            text = card["fix_flow"]["abort"][result["reason"]]
            assert set(_PLACEHOLDER_RE.findall(text)) <= given, f"{where}.abort.{result['reason']}"
            continue
        step = card["fix_flow"]["step"][result["step_id"]]
        assert step["title"], f"{where}.step.{result['step_id']}.title"
        if result["type"] is FlowResultType.MENU:
            assert list(step["menu_options"]) == list(result["menu_options"]), where
            assert all(step["menu_options"].values()), where
            assert set(_PLACEHOLDER_RE.findall(step["description"])) <= given, where
        else:
            assert result["type"] is FlowResultType.FORM
            fields = {str(key) for key in result["data_schema"].schema}
            assert fields <= set(step.get("data", {})), where
            assert step["description"], f"{where}.step.{result['step_id']}.description"
            # A form's text may name what the card itself names: the tag limit
            # card's does, and Home Assistant's confirmation is handed them.
            named = given | set(issue.translation_placeholders or {})
            assert set(_PLACEHOLDER_RE.findall(step["description"])) <= named, where


def issue_of(hass: HomeAssistant, issue_id: str) -> ir.IssueEntry | None:
    return ir.async_get(hass).async_get_issue(DOMAIN, issue_id)


# --------------------------------------------------------------------------
# No flow shows a step it has no method for
# --------------------------------------------------------------------------


def _steps_shown_and_defined() -> list[tuple[str, str, set[str], set[str]]]:
    found = []
    for path in sorted(COMPONENT.glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.ClassDef):
                continue
            defined = {
                item.name.removeprefix("async_step_")
                for item in node.body
                if isinstance(item, ast.AsyncFunctionDef) and item.name.startswith("async_step_")
            }
            shown: set[str] = set()
            for call in ast.walk(node):
                if not (
                    isinstance(call, ast.Call)
                    and isinstance(call.func, ast.Attribute)
                    and call.func.attr in ("async_show_menu", "async_show_form")
                ):
                    continue
                for keyword in call.keywords:
                    if keyword.arg == "step_id":
                        assert isinstance(keyword.value, ast.Constant), (
                            f"{path.name}: {node.name} shows a step whose id is not written out"
                        )
                        shown.add(keyword.value.value)
                    if keyword.arg == "menu_options":
                        assert isinstance(keyword.value, ast.List)
                        shown.update(option.value for option in keyword.value.elts)
            if shown:
                found.append((path.name, node.name, shown, defined))
    return found


def test_every_step_a_flow_shows_or_offers_is_a_step_it_has() -> None:
    """What the flow manager checks when the dialog opens, for every flow at once.

    A form or a menu is shown under a step id, and the answer to it is handed
    to ``async_step_<id>``; a menu's choices are step ids too. A flow that
    names one it has no method for cannot be opened from the screen.
    """
    flows = _steps_shown_and_defined()
    names = {name for _file, name, _shown, _defined in flows}
    assert {
        "TagQuotaRepairFlow",
        "BringYearsRepairFlow",
        "EntityRenamedRepairFlow",
        "EntityReplacedRepairFlow",
    } <= names
    for file, name, shown, defined in flows:
        assert shown <= defined, f"{file}: {name} has no async_step_ for {sorted(shown - defined)}"


def test_these_are_all_the_cards_that_open_a_dialog() -> None:
    """A new kind of fixable card belongs in this file: this is where it is noticed."""
    fixable: set[str] = set()
    for path in sorted(COMPONENT.glob("*.py")):
        for call in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Attribute)
                and call.func.attr == "async_create_issue"
            ):
                keywords = {keyword.arg: keyword.value for keyword in call.keywords}
                if keywords["is_fixable"].value:
                    fixable.add(keywords["translation_key"].id)
    assert fixable == {
        "ISSUE_TAG_QUOTA",
        "ISSUE_BRING_YEARS",
        "ISSUE_ENTITY_RENAMED",
        "ISSUE_ENTITY_REPLACED",
    }
    for strings in STRINGS.values():
        with_dialog = {key for key, card in strings["issues"].items() if "fix_flow" in card}
        assert with_dialog == {
            ISSUE_TAG_QUOTA,
            ISSUE_BRING_YEARS,
            ISSUE_ENTITY_RENAMED,
            ISSUE_ENTITY_REPLACED,
        }


# --------------------------------------------------------------------------
# Over the tag limit: the entity picker
# --------------------------------------------------------------------------


async def test_the_tag_limit_card_opens_on_the_picker_and_saves_what_is_chosen(
    hass: HomeAssistant, client, loaded
) -> None:
    kept, dropped = renamed.register(hass, "kept"), renamed.register(hass, "dropped")
    entry = await loaded(renamed.make_entry(hass, [kept, dropped]))
    repairs.async_raise_tag_quota_issue(hass, entry, [dropped], 3)
    issue = issue_of(hass, repairs.issue_id(entry, ISSUE_TAG_QUOTA))

    form = await open_card(hass, issue)
    assert form["type"] is FlowResultType.FORM
    assert form["step_id"] == "confirm"

    result = await answer(hass, issue, form, {CONF_ENTITIES: [kept]})
    await renamed.settle(hass)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_ENTITIES] == [kept]
    assert issue_of(hass, issue.issue_id) is None


# --------------------------------------------------------------------------
# Bring the years
# --------------------------------------------------------------------------


async def test_the_bring_years_card_opens_and_starts_the_import(
    hass: HomeAssistant, client, loaded
) -> None:
    entry = await loaded(renamed.make_entry(hass, [renamed.register(hass, "energy")]))
    repairs.async_raise_bring_years_issue(hass, entry)
    issue = issue_of(hass, repairs.issue_id(entry, ISSUE_BRING_YEARS))

    form = await open_card(hass, issue)
    assert form["type"] is FlowResultType.FORM
    assert form["step_id"] == "confirm"

    with patch("custom_components.tag_historian.async_start_import", AsyncMock()) as start:
        result = await answer(hass, issue, form, {})

    assert result["type"] is FlowResultType.CREATE_ENTRY
    start.assert_awaited_once()
    assert start.await_args.kwargs == {"statistics": True}
    assert issue_of(hass, issue.issue_id) is None


async def test_a_bring_years_card_that_is_refused_says_why_and_stays(
    hass: HomeAssistant, client, loaded
) -> None:
    entry = await loaded(renamed.make_entry(hass, [renamed.register(hass, "energy")]))
    repairs.async_raise_bring_years_issue(hass, entry)
    issue = issue_of(hass, repairs.issue_id(entry, ISSUE_BRING_YEARS))

    refusal = HomeAssistantError(translation_domain=DOMAIN, translation_key="key_rejected")
    with patch("custom_components.tag_historian.async_start_import", AsyncMock(side_effect=refusal)):
        result = await answer(hass, issue, await open_card(hass, issue), {})
    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "key_rejected"
    assert issue_of(hass, issue.issue_id) is not None

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
    repairs.async_raise_bring_years_issue(hass, entry)
    result = await answer(hass, issue, await open_card(hass, issue), {})
    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "not_loaded"
    assert issue_of(hass, issue.issue_id) is not None


# --------------------------------------------------------------------------
# Renamed in Home Assistant: rename the tag, or start a new one
# --------------------------------------------------------------------------


async def _renamed_card(hass: HomeAssistant, loaded) -> tuple[MockConfigEntry, ir.IssueEntry]:
    old = renamed.register(hass, "energy_2")
    entry = await loaded(renamed.make_entry(hass, [old]))
    await renamed.rename(hass, old, "sensor.energy")
    issue = issue_of(hass, renamed_issue_id(entry, "sensor.energy"))
    assert issue is not None and issue.translation_key == ISSUE_ENTITY_RENAMED
    return entry, issue


async def test_the_renamed_card_opens_on_its_two_choices(hass: HomeAssistant, client, loaded) -> None:
    _entry, issue = await _renamed_card(hass, loaded)

    menu = await open_card(hass, issue)

    assert menu["type"] is FlowResultType.MENU
    assert menu["step_id"] == "rename_choice"
    assert menu["menu_options"] == ["rename_tag", "new_tag"]


async def test_the_renamed_card_renames_the_tag(hass: HomeAssistant, client, loaded) -> None:
    entry, issue = await _renamed_card(hass, loaded)

    result = await choose(hass, issue, await open_card(hass, issue), "rename_tag")
    await renamed.settle(hass)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    client.async_rename_tag.assert_awaited_once_with("sensor.energy_2", "sensor.energy")
    assert entry.options[CONF_SEND_AS] == {}
    assert issue_of(hass, issue.issue_id) is None


async def test_the_renamed_card_starts_a_new_tag(hass: HomeAssistant, client, loaded) -> None:
    entry, issue = await _renamed_card(hass, loaded)

    result = await choose(hass, issue, await open_card(hass, issue), "new_tag")
    await renamed.settle(hass)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    client.async_rename_tag.assert_not_awaited()
    assert entry.options[CONF_SEND_AS] == {}
    assert issue_of(hass, issue.issue_id) is None


@pytest.mark.parametrize(
    ("answered", "reason"),
    [
        (LineageResult(LineageOutcome.UNAVAILABLE, "timeout"), "carry_unavailable"),
        (LineageResult(LineageOutcome.REFUSED, "No."), "carry_refused"),
    ],
)
async def test_a_rename_that_is_not_done_says_so_and_the_card_stays(
    hass: HomeAssistant, client, loaded, answered, reason
) -> None:
    entry, issue = await _renamed_card(hass, loaded)
    client.async_rename_tag.return_value = answered

    result = await choose(hass, issue, await open_card(hass, issue), "rename_tag")

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == reason
    assert entry.options[CONF_SEND_AS] == {"sensor.energy": "sensor.energy_2"}
    assert issue_of(hass, issue.issue_id) is not None


# --------------------------------------------------------------------------
# Renamed to a name that is a tag already: merge, or keep apart
# --------------------------------------------------------------------------


async def _merge_card(hass: HomeAssistant, client, loaded) -> tuple[MockConfigEntry, ir.IssueEntry]:
    client.async_get_tag_index.return_value = {
        "sensor.energy": "sensor.energy",
        "sensor.energy_2": "sensor.energy_2",
    }
    old_meter, new_meter = renamed.register(hass, "energy"), renamed.register(hass, "energy_2")
    entry = await loaded(renamed.make_entry(hass, [old_meter, new_meter]))
    er.async_get(hass).async_remove(old_meter)
    await hass.async_block_till_done()
    await renamed.rename(hass, new_meter, "sensor.energy")
    issue = issue_of(hass, renamed_issue_id(entry, "sensor.energy"))
    assert issue is not None and issue.data["merge"] == "yes"
    return entry, issue


async def test_the_merge_card_opens_on_its_two_choices(hass: HomeAssistant, client, loaded) -> None:
    _entry, issue = await _merge_card(hass, client, loaded)

    menu = await open_card(hass, issue)

    assert menu["type"] is FlowResultType.MENU
    assert menu["step_id"] == "merge_choice"
    assert menu["menu_options"] == ["merge_tags", "keep_apart"]


async def test_the_merge_card_merges_the_two_tags(hass: HomeAssistant, client, loaded) -> None:
    entry, issue = await _merge_card(hass, client, loaded)

    result = await choose(hass, issue, await open_card(hass, issue), "merge_tags")
    await renamed.settle(hass)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    client.async_merge_tags.assert_awaited_once_with("sensor.energy_2", "sensor.energy")
    assert entry.options[CONF_SEND_AS] == {}
    assert issue_of(hass, issue.issue_id) is None


async def test_the_merge_card_keeps_the_two_apart(hass: HomeAssistant, client, loaded) -> None:
    entry, issue = await _merge_card(hass, client, loaded)

    result = await choose(hass, issue, await open_card(hass, issue), "keep_apart")
    await renamed.settle(hass)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    client.async_merge_tags.assert_not_awaited()
    assert entry.options[CONF_SEND_AS] == {}
    assert issue_of(hass, issue.issue_id) is None


# --------------------------------------------------------------------------
# A device replaced: keep its years, or say they are two devices
# --------------------------------------------------------------------------


async def _replaced_card(
    hass: HomeAssistant, loaded, freezer
) -> tuple[MockConfigEntry, str, str, ir.IssueEntry]:
    entry, old, new = await replaced.replaced(hass, loaded, freezer)
    await replaced.watch(hass, entry).async_scan()
    issue = replaced.card(hass, entry, old, new)
    assert issue is not None and issue.translation_key == ISSUE_ENTITY_REPLACED
    return entry, old, new, issue


async def test_the_replaced_card_opens_on_its_two_choices(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    _entry, _old, _new, issue = await _replaced_card(hass, loaded, freezer)

    menu = await open_card(hass, issue)

    assert menu["type"] is FlowResultType.MENU
    assert menu["step_id"] == "replaced_choice"
    assert menu["menu_options"] == ["keep_years", "not_replaced"]


async def test_the_replaced_card_keeps_the_years(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    entry, _old, new, issue = await _replaced_card(hass, loaded, freezer)

    result = await choose(hass, issue, await open_card(hass, issue), "keep_years")
    await hass.async_block_till_done(wait_background_tasks=True)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    client.async_rename_tag.assert_awaited_once_with("sensor.old_meter", "sensor.new_meter")
    assert entry.options[CONF_ENTITIES] == [new]
    assert issue_of(hass, issue.issue_id) is None


async def test_the_replaced_card_takes_no_for_an_answer(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    entry, old, _new, issue = await _replaced_card(hass, loaded, freezer)

    result = await choose(hass, issue, await open_card(hass, issue), "not_replaced")

    assert result["type"] is FlowResultType.CREATE_ENTRY
    client.async_rename_tag.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [old]
    assert issue_of(hass, issue.issue_id) is None
    assert await replaced.watch(hass, entry).async_scan() == [], "and it is not asked again"


async def test_a_replaced_card_that_cannot_reach_tag_historian_says_so_and_stays(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    entry, old, _new, issue = await _replaced_card(hass, loaded, freezer)
    client.async_rename_tag.return_value = LineageResult(LineageOutcome.UNAVAILABLE, "timeout")

    result = await choose(hass, issue, await open_card(hass, issue), "keep_years")

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "carry_unavailable"
    assert entry.options[CONF_ENTITIES] == [old]
    assert issue_of(hass, issue.issue_id) is not None


async def test_a_replaced_card_opened_after_the_old_entity_came_back_says_so_and_goes(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    """The dialog that opens is the refusal: a card that no longer applies shows no menu."""
    entry, old, _new, issue = await _replaced_card(hass, loaded, freezer)
    replaced.register(hass, "old_meter")

    result = await open_card(hass, issue)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "no_longer_applies"
    assert entry.options[CONF_ENTITIES] == [old]
    assert issue_of(hass, issue.issue_id) is None


async def test_a_replaced_card_of_an_entry_disabled_while_running_changes_nothing_and_stays(
    hass: HomeAssistant, client, loaded, freezer
) -> None:
    """Disabled after Home Assistant started: the integration is loaded, and the card is its own."""
    entry, old, _new, issue = await _replaced_card(hass, loaded, freezer)
    await hass.config_entries.async_set_disabled_by(entry.entry_id, ConfigEntryDisabler.USER)
    await hass.async_block_till_done()

    result = await choose(hass, issue, await open_card(hass, issue), "keep_years")

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "not_loaded"
    client.async_rename_tag.assert_not_awaited()
    assert entry.options[CONF_ENTITIES] == [old]
    assert issue_of(hass, issue.issue_id) is not None


# --------------------------------------------------------------------------
# Where there is no flow of this integration's to open
# --------------------------------------------------------------------------


async def test_a_card_of_an_entry_disabled_before_the_start_is_home_assistants_own_confirmation(
    hass: HomeAssistant, client, freezer
) -> None:
    """README, "A device was replaced": what the card is when the integration was never loaded.

    The card is kept across a restart (it is persistent). When no entry was
    enabled as Home Assistant started, none is set up, so nothing of the
    integration is loaded, and Home Assistant shows its own confirmation in
    place of the two choices - under the card's own "confirm" words.
    Confirming it changes nothing and removes the card; enabled again, the
    entry finds the pair at its first look, minutes later, and raises it anew.
    """
    old = replaced.register(hass, "old_meter")
    entry = replaced.make_entry(hass, [old])
    with (
        patch(replaced.CLIENT_PATHS[0], return_value=client),
        patch(replaced.CLIENT_PATHS[1], return_value=client),
    ):
        # A first run, to have the card as the integration raises it...
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await replaced.watch(hass, entry).async_scan()
        replaced.remove(hass, old)
        freezer.tick(timedelta(hours=1))
        new = replaced.register(hass, "new_meter")
        await replaced.watch(hass, entry).async_scan()
        issue = replaced.card(hass, entry, old, new)
        assert issue is not None and issue.is_persistent
        await hass.config_entries.async_set_disabled_by(entry.entry_id, ConfigEntryDisabler.USER)
        await hass.async_block_till_done()
        assert replaced.card(hass, entry, old, new) is not None, "disabling keeps the card"

        # ...and then the restart, as far as the repairs flow manager can
        # tell one: it asks whether the integration is loaded, and after a
        # start with its only entry disabled it is not.
        hass.config.components.remove(DOMAIN)

        form = await open_card(hass, issue)
        assert form["type"] is FlowResultType.FORM
        assert form["step_id"] == "confirm"
        assert not form["data_schema"].schema, "nothing to choose: a plain confirmation"

        result = await answer(hass, issue, form, {})
        await hass.async_block_till_done(wait_background_tasks=True)

        assert result["type"] is FlowResultType.CREATE_ENTRY
        client.async_rename_tag.assert_not_awaited()
        client.async_merge_tags.assert_not_awaited()
        assert entry.options[CONF_ENTITIES] == [old], "confirming changed nothing"
        assert replaced.card(hass, entry, old, new) is None, "and the card is gone"

        # Enabled again, the pair is still one, and the card comes back: not
        # at once, but when the entry first looks.
        await hass.config_entries.async_set_disabled_by(entry.entry_id, None)
        await hass.async_block_till_done()
        assert entry.state is ConfigEntryState.LOADED
        assert replaced.card(hass, entry, old, new) is None, "not before the first look"
        freezer.tick(timedelta(seconds=REPLACEMENT_FIRST_SCAN_SECONDS + 1))
        async_fire_time_changed(hass)
        await hass.async_block_till_done(wait_background_tasks=True)
        again = replaced.card(hass, entry, old, new)
        assert again is not None
        menu = await open_card(hass, again)
        assert menu["type"] is FlowResultType.MENU
        assert menu["menu_options"] == ["keep_years", "not_replaced"]

        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_a_disabled_entrys_card_is_the_integrations_own_while_another_entry_runs(
    hass: HomeAssistant, client, freezer
) -> None:
    """README, "A device was replaced": Home Assistant's confirmation is per integration, not per entry.

    The same start as above, with a second account that is enabled: that one
    is set up, so the integration is loaded, and the disabled entry's card
    opens on its own two choices. Yes changes nothing and says so, and the
    card stays.
    """
    old = replaced.register(hass, "old_meter")
    entry = replaced.make_entry(hass, [old])
    other = MockConfigEntry(
        domain=DOMAIN,
        title="Another account",
        data=dict(entry.data),
        options={**entry.options, CONF_ENTITIES: []},
        unique_id="99999999-2222-3333-4444-555555555555",
    )
    other.add_to_hass(hass)
    with (
        patch(replaced.CLIENT_PATHS[0], return_value=client),
        patch(replaced.CLIENT_PATHS[1], return_value=client),
    ):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        assert other.state is ConfigEntryState.LOADED
        await replaced.watch(hass, entry).async_scan()
        replaced.remove(hass, old)
        freezer.tick(timedelta(hours=1))
        new = replaced.register(hass, "new_meter")
        await replaced.watch(hass, entry).async_scan()
        issue = replaced.card(hass, entry, old, new)
        assert issue is not None

        # The restart with one entry disabled: neither is set up, and then
        # the enabled one is, which loads the integration.
        await hass.config_entries.async_set_disabled_by(entry.entry_id, ConfigEntryDisabler.USER)
        assert await hass.config_entries.async_unload(other.entry_id)
        await hass.async_block_till_done()
        hass.config.components.remove(DOMAIN)
        assert await hass.config_entries.async_setup(other.entry_id)
        await hass.async_block_till_done()
        assert DOMAIN in hass.config.components
        assert entry.state is ConfigEntryState.NOT_LOADED

        menu = await open_card(hass, issue)
        assert menu["type"] is FlowResultType.MENU
        assert menu["menu_options"] == ["keep_years", "not_replaced"]
        result = await choose(hass, issue, menu, "keep_years")

        assert result["type"] is FlowResultType.ABORT
        assert result["reason"] == "not_loaded"
        client.async_rename_tag.assert_not_awaited()
        assert entry.options[CONF_ENTITIES] == [old]
        assert replaced.card(hass, entry, old, new) is not None, "the card stays"

        assert await hass.config_entries.async_unload(other.entry_id)
        await hass.async_block_till_done()


async def test_a_renamed_card_of_an_entry_disabled_before_the_start_is_confirmed_and_comes_back(
    hass: HomeAssistant, client
) -> None:
    """The renamed card is kept across a restart too, and gets the same confirmation."""
    old_name = renamed.register(hass, "energy_2")
    entry = renamed.make_entry(hass, [old_name])
    with (
        patch(renamed.CLIENT_PATHS[0], return_value=client),
        patch(renamed.CLIENT_PATHS[1], return_value=client),
    ):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await renamed.rename(hass, old_name, "sensor.energy")
        issue = issue_of(hass, renamed_issue_id(entry, "sensor.energy"))
        assert issue is not None and issue.is_persistent
        await hass.config_entries.async_set_disabled_by(entry.entry_id, ConfigEntryDisabler.USER)
        await hass.async_block_till_done()
        assert issue_of(hass, issue.issue_id) is not None, "disabling keeps the card"
        hass.config.components.remove(DOMAIN)

        form = await open_card(hass, issue)
        assert form["type"] is FlowResultType.FORM
        assert form["step_id"] == "confirm"
        result = await answer(hass, issue, form, {})
        await hass.async_block_till_done(wait_background_tasks=True)

        assert result["type"] is FlowResultType.CREATE_ENTRY
        client.async_rename_tag.assert_not_awaited()
        assert entry.options[CONF_SEND_AS] == {"sensor.energy": "sensor.energy_2"}
        assert issue_of(hass, issue.issue_id) is None

        # Enabled again, the rename is still waiting, and its card is raised anew.
        await hass.config_entries.async_set_disabled_by(entry.entry_id, None)
        await renamed.settle(hass)
        again = issue_of(hass, issue.issue_id)
        assert again is not None
        menu = await open_card(hass, again)
        assert menu["type"] is FlowResultType.MENU
        assert menu["menu_options"] == ["rename_tag", "new_tag"]

        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()


async def test_a_card_whose_entry_is_gone_is_a_plain_confirmation(
    hass: HomeAssistant, client, loaded
) -> None:
    """The entry was removed while the card was on screen: confirming is all there is."""
    await loaded(renamed.make_entry(hass, [renamed.register(hass, "energy")]))
    gone = MockConfigEntry(domain=DOMAIN, title="Gone")
    repairs.async_raise_tag_quota_issue(hass, gone, [], 1)
    issue = issue_of(hass, repairs.issue_id(gone, ISSUE_TAG_QUOTA))

    form = await open_card(hass, issue)
    assert form["type"] is FlowResultType.FORM
    assert form["step_id"] == "confirm"
    assert not form["data_schema"].schema
    result = await answer(hass, issue, form, {})

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert issue_of(hass, issue.issue_id) is None
