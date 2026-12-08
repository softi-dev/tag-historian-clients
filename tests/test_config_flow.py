"""The screens a user actually walks through, and every way they can fail."""

from __future__ import annotations

import dataclasses
import json
import re
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import voluptuous as vol
from homeassistant.config_entries import SOURCE_REAUTH, SOURCE_USER, ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.exceptions import HomeAssistantError
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.tag_historian.api import (
    QuotaSnapshot,
    TagHistorianAuthError,
    TagHistorianConnectionError,
    TagHistorianPermissionError,
    TagHistorianUnavailableError,
)
from custom_components.tag_historian.config_flow import CONF_SHOW_ALL, signup_url
from custom_components.tag_historian.const import (
    CONF_API_KEY,
    CONF_ENTITIES,
    CONF_FAST_POWER,
    CONF_FOLLOW_RENAMES,
    CONF_HOST,
    CONF_IMPORT_ON_SETUP,
    CONF_MIN_INTERVAL,
    CONF_OWN_TAG_SINCE,
    CONF_SEND_AS,
    CONF_SHARE_LOCATION,
    DIALOG_TIMEOUT_SECONDS,
    DOMAIN,
    MAX_IMPORT_DAYS,
    SIGNUP_URL,
)

from .conftest import (
    STUB_ACCOUNT,
    STUB_ALLOWANCE,
    STUB_QUOTA,
    TRANSLATIONS_DIR,
    make_client,
    words_in,
)

CREDENTIALS = {CONF_HOST: "api.taghistorian.com", CONF_API_KEY: "not-a-real-key"}
CLIENT_PATH = "custom_components.tag_historian.config_flow.TagHistorianClient"
SETUP_PATH = "custom_components.tag_historian.async_setup_entry"


@pytest.fixture
def house(hass: HomeAssistant) -> None:
    """A small but representative Home Assistant."""
    hass.states.async_set(
        "sensor.house_power",
        "1500",
        {"device_class": "power", "state_class": "measurement", "unit_of_measurement": "W"},
    )
    hass.states.async_set(
        "sensor.outdoor_temperature",
        "21.5",
        {"device_class": "temperature", "state_class": "measurement"},
    )
    hass.states.async_set("binary_sensor.heat_pump_running", "on", {"device_class": "running"})
    hass.states.async_set("climate.living_room", "heat", {"current_temperature": 21.0})
    hass.states.async_set("sensor.phone_battery", "88", {"device_class": "battery"})


async def _open_choose(hass: HomeAssistant, entry):
    """Configure, then the menu's "change what you keep history for"."""
    result = await hass.config_entries.options.async_init(entry.entry_id)
    assert result["type"] is FlowResultType.MENU
    assert result["menu_options"] == ["choose", "import_history"]
    return await hass.config_entries.options.async_configure(
        result["flow_id"], {"next_step_id": "choose"}
    )


async def _start(hass: HomeAssistant, client):
    with patch(CLIENT_PATH, return_value=client):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        return await hass.config_entries.flow.async_configure(
            result["flow_id"], CREDENTIALS
        )


async def _bring_history(hass: HomeAssistant, result, bring: bool = True):
    """The last screen of a new entry: bring the history Home Assistant already has."""
    assert result["step_id"] == "history"
    return await hass.config_entries.flow.async_configure(
        result["flow_id"], {CONF_IMPORT_ON_SETUP: bring}
    )


async def test_the_last_screen_offers_the_history_ticked_and_says_the_time_zone_goes_too(
    hass: HomeAssistant, house
) -> None:
    """Ticked by default; unticked is kept as unticked; the zone is disclosed, not asked."""
    await hass.config.async_update(time_zone="Europe/Stockholm")
    client = make_client()

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await _start(hass, client)
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {CONF_ENTITIES: ["sensor.house_power"], CONF_MIN_INTERVAL: 10}
        )
        result = await hass.config_entries.flow.async_configure(result["flow_id"], {})

        assert result["step_id"] == "history"
        assert result["data_schema"]({})[CONF_IMPORT_ON_SETUP] is True
        assert result["description_placeholders"]["time_zone"] == "Europe/Stockholm"
        assert result["description_placeholders"]["selected"] == "1"

        result = await _bring_history(hass, result, bring=False)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["options"][CONF_IMPORT_ON_SETUP] is False
    # Nothing is sent from the flow: the entry's setup proposes and imports.
    client.async_propose_time_zone.assert_not_called()
    client.async_start_import.assert_not_called()


async def test_happy_path_creates_an_entry(hass: HomeAssistant, house) -> None:
    """Connect, choose, review, done."""
    client = make_client()

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        assert result["step_id"] == "user"

        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], CREDENTIALS
        )
        assert result["step_id"] == "select"

        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                CONF_ENTITIES: ["sensor.house_power", "sensor.outdoor_temperature"],
                CONF_MIN_INTERVAL: 10,
            },
        )
        assert result["step_id"] == "review"

        result = await hass.config_entries.flow.async_configure(result["flow_id"], {})
        assert result["step_id"] == "history", "and the last screen: the history already there"
        result = await _bring_history(hass, result)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["title"] == "Test House"
    assert result["data"] == CREDENTIALS
    assert result["options"] == {
        CONF_ENTITIES: ["sensor.house_power", "sensor.outdoor_temperature"],
        CONF_MIN_INTERVAL: 10,
        # Off unless asked for: renaming a tag is a decision about the
        # customer's data, offered on a repair card instead (renames.py).
        CONF_FOLLOW_RENAMES: False,
        # Off unless ticked: more readings of the power sensors spend more of
        # the daily allowance.
        CONF_FAST_POWER: False,
        # Off unless ticked: the location is the user's to give (place.py).
        CONF_SHARE_LOCATION: False,
        # On unless unticked: the entry's first setup brings the history
        # Home Assistant already has (__init__._async_bring_years).
        CONF_IMPORT_ON_SETUP: True,
    }
    # The stable customer id, not the host - two entries for one account would
    # send every reading twice and bill for it twice.
    assert result["result"].unique_id == STUB_ACCOUNT["customerId"]


async def test_the_quota_is_visible_while_choosing(hass: HomeAssistant, house) -> None:
    """Every number on the picker screen comes from the API response."""
    result = await _start(hass, make_client())

    placeholders = result["description_placeholders"]
    assert placeholders["tag_limit"] == str(STUB_QUOTA.tag_limit)
    assert placeholders["tags_in_use"] == str(STUB_QUOTA.current_tag_count)
    assert placeholders["tags_available"] == str(STUB_QUOTA.tags_available)
    # climate.living_room is counted as an entity but it is not a measurement,
    # so it is held back behind "show every entity" rather than listed.
    assert placeholders["entity_count"] == "5"
    assert placeholders["offered_count"] == "4"
    assert placeholders["hidden_count"] == "1"


async def test_review_recomputes_the_numbers_after_submission(
    hass: HomeAssistant, house
) -> None:
    """Screen 3 is exact where screen 2 was only a starting point."""
    result = await _start(hass, make_client())
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {
            CONF_ENTITIES: ["sensor.house_power", "sensor.phone_battery"],
            CONF_MIN_INTERVAL: 10,
        },
    )

    placeholders = result["description_placeholders"]
    assert placeholders["selected"] == "2"
    assert placeholders["new_tags"] == "2"
    assert placeholders["tags_available"] == str(STUB_QUOTA.tags_available)
    # 2 entities x 8640 readings/day at a 10 s floor.
    assert placeholders["readings_per_day"] == "17 280"
    assert placeholders["daily_limit"] == "120 000"
    assert placeholders["percent"] == "14"


async def test_existing_tags_do_not_spend_the_budget_again(
    hass: HomeAssistant, house
) -> None:
    """Re-selecting an entity that already has history costs no new tag.

    The quota counts TAGS, so a name that exists already needs no free slot.
    Counting ``len(selected)`` instead of the set difference against
    ``GET /api/tags`` would tell a user they are over quota when they are not,
    and talk them into deselecting entities that were costing them nothing.
    """
    client = make_client(tags={"sensor.house_power"})
    result = await _start(hass, client)
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {
            CONF_ENTITIES: ["sensor.house_power", "sensor.outdoor_temperature"],
            CONF_MIN_INTERVAL: 10,
        },
    )

    assert result["description_placeholders"]["selected"] == "2"
    assert result["description_placeholders"]["new_tags"] == "1"


async def test_over_quota_selection_is_trimmed_to_the_available_budget(
    hass: HomeAssistant, house
) -> None:
    """The review screen blocks a selection that would be refused.

    Trimming keeps the best-ranked entities, so 'Trim' removes exactly the ones
    the ranking would have shown at the bottom of the list.
    """
    tight = QuotaSnapshot(
        tag_limit=3,
        current_tag_count=2,
        measurements_per_day_limit=120000,
        measurements_today=0,
        storage_limit_bytes=1,
        current_storage_bytes=0,
    )
    client = make_client(quota=tight)

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], CREDENTIALS
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                CONF_ENTITIES: [
                    "sensor.outdoor_temperature",
                    "sensor.house_power",
                    "binary_sensor.heat_pump_running",
                ],
                CONF_MIN_INTERVAL: 10,
            },
        )
        assert result["step_id"] == "review_trim"
        assert result["description_placeholders"]["overflow"] == "2"

        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"trim_to_fit": True}
        )
        result = await _bring_history(hass, result)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["options"][CONF_ENTITIES] == ["sensor.house_power"]


async def test_over_quota_can_be_accepted_deliberately(
    hass: HomeAssistant, house
) -> None:
    """Unticking 'trim' is the user saying they would rather keep the list."""
    tight = QuotaSnapshot(
        tag_limit=3,
        current_tag_count=2,
        measurements_per_day_limit=120000,
        measurements_today=0,
        storage_limit_bytes=1,
        current_storage_bytes=0,
    )

    with patch(CLIENT_PATH, return_value=make_client(quota=tight)), patch(
        SETUP_PATH, return_value=True
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], CREDENTIALS
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                CONF_ENTITIES: ["sensor.house_power", "sensor.outdoor_temperature"],
                CONF_MIN_INTERVAL: 10,
            },
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"trim_to_fit": False}
        )
        result = await _bring_history(hass, result)

    assert len(result["options"][CONF_ENTITIES]) == 2


@pytest.mark.parametrize(
    ("side_effect", "expected_error"),
    [
        (TagHistorianAuthError("nope"), "invalid_auth"),
        (TagHistorianConnectionError("dns"), "cannot_connect"),
        (TagHistorianPermissionError("blocked"), "account_blocked"),
        # Only a 503 with reason sign_in_unavailable proves Tag Historian
        # answered: the address is right, and the key was not refused - it
        # could not be checked just now.
        (
            TagHistorianUnavailableError(
                "/api/customers/me", reason="sign_in_unavailable", retry_after=40
            ),
            "key_not_checked",
        ),
        # A 503 without that reason may not be Tag Historian at all: nothing
        # is said about the address being right or about the key.
        (TagHistorianUnavailableError("/api/customers/me"), "unavailable"),
    ],
)
async def test_connect_failures_say_which_one_it_was(
    hass: HomeAssistant, side_effect, expected_error
) -> None:
    """Different problems need different fixes - and a 503 needs none but a minute."""
    client = make_client()
    client.async_validate.side_effect = side_effect

    result = await _start(hass, client)

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "user"
    assert result["errors"] == {"base": expected_error}


async def test_a_read_only_key_is_named_as_such(hass: HomeAssistant) -> None:
    """A Read-scoped key passes /me and fails everything that needs Editor.

    Including the write endpoint, so catching it here turns a silent failure at
    3am into a setup error that names the actual fix.
    """
    client = make_client()
    client.async_get_quota.side_effect = TagHistorianPermissionError("read only")

    result = await _start(hass, client)

    assert result["errors"] == {"base": "read_only_key"}


@pytest.mark.parametrize(
    ("reason", "expected_error"),
    [("sign_in_unavailable", "key_not_checked"), ("", "unavailable_known_host")],
)
async def test_a_503_after_the_first_call_is_still_not_cannot_connect(
    hass: HomeAssistant, reason, expected_error
) -> None:
    """/api/customers/me answered with this account, so the address is right:
    a 503 after it is not sent to the address."""
    client = make_client()
    client.async_get_quota.side_effect = TagHistorianUnavailableError(
        "/api/usage/limits", reason=reason, retry_after=35
    )

    result = await _start(hass, client)

    assert result["errors"] == {"base": expected_error}


@pytest.mark.parametrize("call", ["async_get_quota", "async_get_tag_names"])
async def test_a_failed_call_after_the_first_does_not_send_to_the_address(
    hass: HomeAssistant, call
) -> None:
    """/api/customers/me answered with this account, so a later failure - a
    dropped connection, a timeout, a 502 - is not the address either."""
    client = make_client()
    getattr(client, call).side_effect = TagHistorianConnectionError(
        "/api/usage/limits answered 502"
    )

    result = await _start(hass, client)

    assert result["errors"] == {"base": "cannot_connect_known_host"}


async def test_an_inactive_account_is_named_as_such(hass: HomeAssistant) -> None:
    client = make_client(account={**STUB_ACCOUNT, "isActive": False})
    result = await _start(hass, client)
    assert result["errors"] == {"base": "account_inactive"}


async def test_an_unverified_account_past_its_grace_period_is_named_as_such(
    hass: HomeAssistant,
) -> None:
    """Detected at setup rather than after a week of missing history."""
    client = make_client(
        account={
            **STUB_ACCOUNT,
            "emailVerified": False,
            "verifyDeadline": "2020-01-01T00:00:00Z",
        }
    )
    result = await _start(hass, client)
    assert result["errors"] == {"base": "email_not_verified"}


async def test_an_unverified_account_inside_its_grace_period_still_works(
    hass: HomeAssistant, house
) -> None:
    """Writing is not blocked yet, so setup must not block either."""
    client = make_client(
        account={
            **STUB_ACCOUNT,
            "emailVerified": False,
            "verifyDeadline": "2099-01-01T00:00:00Z",
        }
    )
    result = await _start(hass, client)
    assert result["step_id"] == "select"


async def test_the_same_account_cannot_be_added_twice(hass: HomeAssistant) -> None:
    """Two entries for one account would double the readings bill."""
    MockConfigEntry(
        domain=DOMAIN, unique_id=STUB_ACCOUNT["customerId"], data=CREDENTIALS
    ).add_to_hass(hass)

    result = await _start(hass, make_client())

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "already_configured"


async def test_reauth_replaces_the_key_in_place(hass: HomeAssistant) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN, unique_id=STUB_ACCOUNT["customerId"], data=CREDENTIALS
    )
    entry.add_to_hass(hass)

    with patch(CLIENT_PATH, return_value=make_client()), patch(
        SETUP_PATH, return_value=True
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": SOURCE_REAUTH, "entry_id": entry.entry_id},
            data=entry.data,
        )
        assert result["step_id"] == "reauth_confirm"

        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {CONF_API_KEY: "a-different-key"}
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reauth_successful"
    assert entry.data[CONF_API_KEY] == "a-different-key"


@pytest.mark.parametrize(
    ("side_effect", "expected_error"),
    [
        (
            TagHistorianUnavailableError(
                "/api/customers/me", reason="sign_in_unavailable", retry_after=40
            ),
            "key_not_checked",
        ),
        (
            TagHistorianUnavailableError("/api/customers/me", retry_after=40),
            "unavailable_known_host",
        ),
        (TagHistorianConnectionError("dns"), "cannot_connect_known_host"),
    ],
)
async def test_reauth_says_a_key_not_checked_and_keeps_the_old_one(
    hass: HomeAssistant, side_effect, expected_error
) -> None:
    """Not "did not accept that key": it was not looked at. Asked again, it can be.

    A 503 without the reason is not called a key not checked either - only
    "could not do this just now", with nothing about an address this form
    does not show. Nor is a connection that failed sent to that address.
    """
    entry = MockConfigEntry(
        domain=DOMAIN, unique_id=STUB_ACCOUNT["customerId"], data=CREDENTIALS
    )
    entry.add_to_hass(hass)

    client = make_client()
    client.async_validate.side_effect = side_effect

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": SOURCE_REAUTH, "entry_id": entry.entry_id},
            data=entry.data,
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {CONF_API_KEY: "a-different-key"}
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "reauth_confirm"
    assert result["errors"] == {"base": expected_error}
    assert entry.data[CONF_API_KEY] == CREDENTIALS[CONF_API_KEY]


def _recording(built: list[dict]):
    """A TagHistorianClient stand-in that records how each screen built it."""

    def _build(*args, **kwargs):
        built.append(kwargs)
        return make_client()

    return _build


async def test_setup_and_reauth_wait_long_enough_for_a_key_not_checked(
    hass: HomeAssistant,
) -> None:
    """The API may take up to about half a minute to say it could not check a key.

    A screen that gave up after the write path's ten seconds said that answer
    as "could not reach that host". Connecting is still bounded by ten
    (test_api).
    """
    entry = MockConfigEntry(
        domain=DOMAIN, unique_id=STUB_ACCOUNT["customerId"], data=CREDENTIALS
    )
    entry.add_to_hass(hass)
    # The reauthentication succeeds and reloads the entry with its setup
    # patched out; what async_unload_entry stops at teardown, so it unloads
    # cleanly rather than with a traceback.
    entry.runtime_data = SimpleNamespace(
        importer=SimpleNamespace(running=False, async_stop=AsyncMock()),
        forwarder=SimpleNamespace(async_shutdown=AsyncMock()),
    )
    built: list[dict] = []

    with patch(CLIENT_PATH, side_effect=_recording(built)), patch(
        SETUP_PATH, return_value=True
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        await hass.config_entries.flow.async_configure(result["flow_id"], CREDENTIALS)
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": SOURCE_REAUTH, "entry_id": entry.entry_id},
            data=entry.data,
        )
        await hass.config_entries.flow.async_configure(
            result["flow_id"], {CONF_API_KEY: "a-different-key"}
        )

    assert built == [{"answer_within": DIALOG_TIMEOUT_SECONDS}] * 2
    assert DIALOG_TIMEOUT_SECONDS > 30


async def test_reauth_refuses_a_key_for_a_different_account(
    hass: HomeAssistant,
) -> None:
    """Otherwise this house's history quietly starts filling someone else's tenant."""
    entry = MockConfigEntry(
        domain=DOMAIN, unique_id=STUB_ACCOUNT["customerId"], data=CREDENTIALS
    )
    entry.add_to_hass(hass)

    other = make_client(account={**STUB_ACCOUNT, "customerId": "99999999-0000-0000-0000-000000000000"})

    with patch(CLIENT_PATH, return_value=other), patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": SOURCE_REAUTH, "entry_id": entry.entry_id},
            data=entry.data,
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {CONF_API_KEY: "someone-elses-key"}
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "wrong_account"
    assert entry.data[CONF_API_KEY] == CREDENTIALS[CONF_API_KEY]


async def test_options_flow_changes_the_selection(hass: HomeAssistant, house) -> None:
    """The selection can be changed without re-adding the integration."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id=STUB_ACCOUNT["customerId"],
        data=CREDENTIALS,
        options={CONF_ENTITIES: ["sensor.house_power"], CONF_MIN_INTERVAL: 10},
    )
    entry.add_to_hass(hass)

    with patch(CLIENT_PATH, return_value=make_client()), patch(
        SETUP_PATH, return_value=True
    ):
        result = await _open_choose(hass, entry)
        assert result["step_id"] == "select"

        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            {
                CONF_ENTITIES: ["sensor.outdoor_temperature", "binary_sensor.heat_pump_running"],
                CONF_MIN_INTERVAL: 30,
            },
        )
        assert result["step_id"] == "review"

        result = await hass.config_entries.options.async_configure(result["flow_id"], {})
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options == {
        CONF_ENTITIES: ["sensor.outdoor_temperature", "binary_sensor.heat_pump_running"],
        CONF_MIN_INTERVAL: 30,
        CONF_FOLLOW_RENAMES: False,
        CONF_FAST_POWER: False,
        CONF_SHARE_LOCATION: False,
        CONF_SEND_AS: {},
    }


async def test_options_flow_keeps_a_new_tag_chosen_on_the_rename_card(
    hass: HomeAssistant, house
) -> None:
    """The finish step writes the options anew; what the rename card decided goes with them.

    Left out, the choice was forgotten with the next change of selection, and
    the history import then read the old tag's history from the entity's new
    id and sent it into the new tag after all (renames.own_tag_since). Kept
    for an entity that is no longer selected, too: selecting it again does
    not make that history its own.
    """
    own = {"sensor.energy": "2026-10-17T08:00:00+00:00"}
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id=STUB_ACCOUNT["customerId"],
        data=CREDENTIALS,
        options={
            CONF_ENTITIES: ["sensor.house_power"],
            CONF_MIN_INTERVAL: 10,
            CONF_OWN_TAG_SINCE: own,
        },
    )
    entry.add_to_hass(hass)

    with patch(CLIENT_PATH, return_value=make_client()), patch(SETUP_PATH, return_value=True):
        result = await _open_choose(hass, entry)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            {CONF_ENTITIES: ["sensor.outdoor_temperature"], CONF_MIN_INTERVAL: 10},
        )
        result = await hass.config_entries.options.async_configure(result["flow_id"], {})
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_ENTITIES] == ["sensor.outdoor_temperature"]
    assert entry.options[CONF_OWN_TAG_SINCE] == own


@pytest.mark.parametrize("answer", [False, True])
async def test_options_flow_keeps_the_answer_to_bring_the_years(
    hass: HomeAssistant, house, answer
) -> None:
    """The setup's last screen is answered once; changing the selection does not forget it.

    Forgotten, the entry read as one set up before that screen existed, and
    was offered the years on a repair card (__init__._async_bring_years) -
    the one that unticked them, too.
    """
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id=STUB_ACCOUNT["customerId"],
        data=CREDENTIALS,
        options={
            CONF_ENTITIES: ["sensor.house_power"],
            CONF_MIN_INTERVAL: 10,
            CONF_IMPORT_ON_SETUP: answer,
        },
    )
    entry.add_to_hass(hass)

    with patch(CLIENT_PATH, return_value=make_client()), patch(SETUP_PATH, return_value=True):
        result = await _open_choose(hass, entry)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            {CONF_ENTITIES: ["sensor.outdoor_temperature"], CONF_MIN_INTERVAL: 10},
        )
        result = await hass.config_entries.options.async_configure(result["flow_id"], {})
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_IMPORT_ON_SETUP] is answer


# --------------------------------------------------------------------------
# D1 - a momentary state must not decide what can be selected
# --------------------------------------------------------------------------


async def test_the_options_flow_opens_when_a_selected_entity_is_unavailable(
    hass: HomeAssistant, house
) -> None:
    """One flat battery must not lock a user out of their own settings.

    The picker's offer list used to be built from entities whose CURRENT state
    was numeric, while the default came from the saved options. EntitySelector
    enforces include_entities server-side with vol.In, so the dialog opened
    pre-filled with a value its own selector rejects: pressing Submit without
    touching anything raised vol.Invalid.

    ``data_schema({})`` here IS pressing Submit without touching anything - it
    applies the schema's own defaults and validates them.
    """
    hass.states.async_set("sensor.house_power", "unavailable")
    hass.states.async_set("sensor.outdoor_temperature", "unknown")

    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id=STUB_ACCOUNT["customerId"],
        data=CREDENTIALS,
        options={
            CONF_ENTITIES: ["sensor.house_power", "sensor.outdoor_temperature"],
            CONF_MIN_INTERVAL: 10,
        },
    )
    entry.add_to_hass(hass)

    with patch(CLIENT_PATH, return_value=make_client()), patch(
        SETUP_PATH, return_value=True
    ):
        result = await _open_choose(hass, entry)
        assert result["step_id"] == "select"

        unchanged = result["data_schema"]({})
        assert set(unchanged[CONF_ENTITIES]) == {
            "sensor.house_power",
            "sensor.outdoor_temperature",
        }

        result = await hass.config_entries.options.async_configure(
            result["flow_id"], unchanged
        )
        assert result["step_id"] == "review"

        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {}
        )
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_ENTITIES] == [
        "sensor.house_power",
        "sensor.outdoor_temperature",
    ]


async def test_an_unavailable_entity_is_still_offered_at_first_setup(
    hass: HomeAssistant,
) -> None:
    """The same root cause, silently omitting entities with no explanation."""
    hass.states.async_set(
        "sensor.house_power",
        "unavailable",
        {"device_class": "power", "state_class": "measurement"},
    )

    result = await _start(hass, make_client())

    assert result["step_id"] == "select"
    schema = result["data_schema"]({})
    assert schema[CONF_ENTITIES] == ["sensor.house_power"]


# --------------------------------------------------------------------------
# D5 - the escape hatch
# --------------------------------------------------------------------------


async def test_the_picker_hides_what_you_operate_and_the_toggle_brings_it_back(
    hass: HomeAssistant, house
) -> None:
    """Hiding by default is not the same as forbidding."""
    result = await _start(hass, make_client())

    assert result["description_placeholders"]["offered_count"] == "4"
    assert result["description_placeholders"]["hidden_count"] == "1"

    # climate.living_room is not selectable while it is hidden...
    with pytest.raises(vol.Invalid):
        result["data_schema"](
            {CONF_ENTITIES: ["climate.living_room"], CONF_MIN_INTERVAL: 10}
        )

    # ...ticking "show every entity" redraws the same screen with all of them...
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {
            CONF_ENTITIES: ["sensor.house_power"],
            CONF_MIN_INTERVAL: 10,
            CONF_SHOW_ALL: True,
        },
    )
    assert result["step_id"] == "select", "the toggle redraws, it does not advance"
    assert result["description_placeholders"]["offered_count"] == "5"
    assert result["description_placeholders"]["hidden_count"] == "0"

    # ...and now it is.
    result["data_schema"](
        {
            CONF_ENTITIES: ["sensor.house_power", "climate.living_room"],
            CONF_MIN_INTERVAL: 10,
            CONF_SHOW_ALL: True,
        }
    )


async def test_what_was_ticked_survives_the_toggle(
    hass: HomeAssistant, house
) -> None:
    """Redrawing the list must not quietly empty the boxes."""
    result = await _start(hass, make_client())
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {
            CONF_ENTITIES: ["sensor.phone_battery"],
            CONF_MIN_INTERVAL: 25,
            CONF_SHOW_ALL: True,
        },
    )

    unchanged = result["data_schema"]({})
    assert unchanged[CONF_ENTITIES] == ["sensor.phone_battery"]
    assert unchanged[CONF_MIN_INTERVAL] == 25


# --------------------------------------------------------------------------
# D8 - an integration that is configured and inert
# --------------------------------------------------------------------------


async def test_an_empty_selection_is_refused_rather_than_set_up(
    hass: HomeAssistant, house
) -> None:
    """An entry that subscribes to nothing looks exactly like a working one."""
    result = await _start(hass, make_client())
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"], {CONF_ENTITIES: [], CONF_MIN_INTERVAL: 10}
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "select"
    assert result["errors"] == {"base": "select_at_least_one"}


async def test_a_full_account_refuses_to_install_an_inert_integration(
    hass: HomeAssistant, house
) -> None:
    """tags_available == 0, so "trim to fit" fits nothing at all.

    The trim emptied the selection, the entry was created with ``entities:
    []``, the forwarder subscribed to nothing, and no repair and no warning
    said so. The user believed they had set it up.
    """
    full = QuotaSnapshot(
        tag_limit=3,
        current_tag_count=3,
        measurements_per_day_limit=120000,
        measurements_today=0,
        storage_limit_bytes=1,
        current_storage_bytes=0,
    )

    with patch(CLIENT_PATH, return_value=make_client(quota=full)), patch(
        SETUP_PATH, return_value=True
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], CREDENTIALS
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {CONF_ENTITIES: ["sensor.house_power"], CONF_MIN_INTERVAL: 10},
        )
        assert result["step_id"] == "review_trim"
        assert result["description_placeholders"]["tags_available"] == "0"

        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"trim_to_fit": True}
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "no_tags_available"
    assert not hass.config_entries.async_entries(DOMAIN)


async def test_a_full_account_still_works_if_the_tags_already_exist(
    hass: HomeAssistant, house
) -> None:
    """Removing and re-adding the integration: no free slots, and none needed."""
    full = QuotaSnapshot(
        tag_limit=3,
        current_tag_count=3,
        measurements_per_day_limit=120000,
        measurements_today=0,
        storage_limit_bytes=1,
        current_storage_bytes=0,
    )
    client = make_client(quota=full, tags={"sensor.house_power"})

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], CREDENTIALS
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {CONF_ENTITIES: ["sensor.house_power"], CONF_MIN_INTERVAL: 10},
        )
        assert result["description_placeholders"]["new_tags"] == "0"
        result = await hass.config_entries.flow.async_configure(result["flow_id"], {})
        result = await _bring_history(hass, result)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["options"][CONF_ENTITIES] == ["sensor.house_power"]


# --------------------------------------------------------------------------
# D7 - "trim to fit" measured in the wrong unit
# --------------------------------------------------------------------------


async def test_trim_is_measured_in_tags_and_actually_fits(
    hass: HomeAssistant, house
) -> None:
    """One free slot, three selected, the lowest-ranked already has a tag.

    ``overflow`` counts NEW TAGS and the cut was ``len(selected) - overflow``,
    which counts ENTITIES. So the trim removed the one entity that was already
    free, kept both of the ones that needed a slot, and finished still needing
    two tags against one - a 422 at the first write. Worst of both: it took
    away something the user asked for AND did not achieve the fit.
    """
    tight = QuotaSnapshot(
        tag_limit=6,
        current_tag_count=5,
        measurements_per_day_limit=120000,
        measurements_today=0,
        storage_limit_bytes=1,
        current_storage_bytes=0,
    )
    # binary_sensor.heat_pump_running is the lowest-ranked of the three, and it
    # is the one whose tag already exists.
    client = make_client(quota=tight, tags={"binary_sensor.heat_pump_running"})

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], CREDENTIALS
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                CONF_ENTITIES: [
                    "sensor.house_power",
                    "sensor.outdoor_temperature",
                    "binary_sensor.heat_pump_running",
                ],
                CONF_MIN_INTERVAL: 10,
            },
        )
        assert result["description_placeholders"]["new_tags"] == "2"
        assert result["description_placeholders"]["tags_available"] == "1"
        assert result["description_placeholders"]["overflow"] == "1"

        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"trim_to_fit": True}
        )
        result = await _bring_history(hass, result)

    kept = result["options"][CONF_ENTITIES]
    new_tags = [e for e in kept if e != "binary_sensor.heat_pump_running"]

    assert len(new_tags) <= 1, f"the trim has to actually fit: {kept}"
    assert "binary_sensor.heat_pump_running" in kept, "it was free; removing it bought nothing"
    assert kept == ["sensor.house_power", "binary_sensor.heat_pump_running"]


async def test_options_flow_refuses_to_show_a_stale_budget(
    hass: HomeAssistant, house
) -> None:
    """No live numbers means no screen - a stale budget is how a surface lies."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id=STUB_ACCOUNT["customerId"],
        data=CREDENTIALS,
        options={CONF_ENTITIES: [], CONF_MIN_INTERVAL: 10},
    )
    entry.add_to_hass(hass)

    client = make_client()
    client.async_get_quota.side_effect = TagHistorianConnectionError("down")

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await _open_choose(hass, entry)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "cannot_connect"


@pytest.mark.parametrize(
    ("reason", "expected"),
    # Something answered either way, so neither is "could not reach".
    [("sign_in_unavailable", "key_not_checked"), ("", "unavailable")],
)
async def test_options_flow_says_when_the_key_could_not_be_checked(
    hass: HomeAssistant, house, reason, expected
) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id=STUB_ACCOUNT["customerId"],
        data=CREDENTIALS,
        options={CONF_ENTITIES: [], CONF_MIN_INTERVAL: 10},
    )
    entry.add_to_hass(hass)

    client = make_client()
    client.async_get_quota.side_effect = TagHistorianUnavailableError(
        "/api/usage/limits", reason=reason
    )

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await _open_choose(hass, entry)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == expected


# --------------------------------------------------------------------------
# The history import, from Configure
# --------------------------------------------------------------------------


@pytest.fixture
def loaded_entry(hass: HomeAssistant, house):
    """An entry Configure can import for: loaded, with a recorder to read."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id=STUB_ACCOUNT["customerId"],
        data=CREDENTIALS,
        options={CONF_ENTITIES: ["sensor.house_power", "sensor.outdoor_temperature"], CONF_MIN_INTERVAL: 10},
    )
    entry.add_to_hass(hass)
    entry.mock_state(hass, ConfigEntryState.LOADED)
    # What async_unload_entry stops at teardown, so the entry unloads cleanly.
    entry.runtime_data = SimpleNamespace(
        importer=SimpleNamespace(running=False, async_stop=AsyncMock()),
        forwarder=SimpleNamespace(async_shutdown=AsyncMock()),
    )
    with patch(
        "custom_components.tag_historian.config_flow.history.recorder_ready", return_value=True
    ), patch("custom_components.tag_historian.history.recorder_ready", return_value=True):
        yield entry


async def _open_import(hass: HomeAssistant, entry):
    result = await hass.config_entries.options.async_init(entry.entry_id)
    return await hass.config_entries.options.async_configure(
        result["flow_id"], {"next_step_id": "import_history"}
    )


async def test_the_import_screen_shows_the_allowance_from_the_api(
    hass: HomeAssistant, loaded_entry
) -> None:
    with patch(CLIENT_PATH, return_value=make_client()):
        result = await _open_import(hass, loaded_entry)

    assert result["step_id"] == "import_history"
    placeholders = result["description_placeholders"]
    assert placeholders["remaining"] == f"{STUB_ALLOWANCE.remaining}"
    assert placeholders["window_days"] == f"{STUB_ALLOWANCE.window_days}"
    defaults = result["data_schema"]({})
    assert defaults[CONF_ENTITIES] == ["sensor.house_power", "sensor.outdoor_temperature"]
    assert defaults["statistics"] is True, "the long-term statistics first, unless unticked"
    assert defaults["days"] == MAX_IMPORT_DAYS, (
        "as far back as either part reaches: the readings stop at the window by themselves"
    )


async def test_submitting_the_import_screen_starts_the_import_and_closes(
    hass: HomeAssistant, loaded_entry
) -> None:
    with patch(CLIENT_PATH, return_value=make_client()), patch(
        "custom_components.tag_historian.async_start_import"
    ) as start:
        result = await _open_import(hass, loaded_entry)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {CONF_ENTITIES: ["sensor.house_power"], "days": 2}
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "import_started"
    start.assert_awaited_once()
    assert start.await_args.args[2:] == (["sensor.house_power"], 2)
    assert start.await_args.kwargs == {"statistics": True}, (
        "the box is ticked unless unticked, so the long-term statistics go first"
    )
    assert loaded_entry.options[CONF_ENTITIES] == [
        "sensor.house_power",
        "sensor.outdoor_temperature",
    ], "starting an import changes nothing in the options, so nothing reloads"


async def test_an_unticked_statistics_box_imports_only_the_readings(
    hass: HomeAssistant, loaded_entry
) -> None:
    with patch(CLIENT_PATH, return_value=make_client()), patch(
        "custom_components.tag_historian.async_start_import"
    ) as start:
        result = await _open_import(hass, loaded_entry)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            {CONF_ENTITIES: ["sensor.house_power"], "statistics": False, "days": 2},
        )

    assert result["reason"] == "import_started"
    start.assert_awaited_once()
    assert start.await_args.kwargs == {"statistics": False}, "unticked: the recorder's readings only"


async def test_a_refused_import_says_what_tag_historian_said(
    hass: HomeAssistant, loaded_entry
) -> None:
    refusal = HomeAssistantError(
        translation_domain=DOMAIN,
        translation_key="import_refused",
        translation_placeholders={"message": "Import allowance used up."},
    )
    with patch(CLIENT_PATH, return_value=make_client()), patch(
        "custom_components.tag_historian.async_start_import", side_effect=refusal
    ):
        result = await _open_import(hass, loaded_entry)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {CONF_ENTITIES: ["sensor.house_power"], "days": 2}
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "import_refused"
    assert result["description_placeholders"] == {"message": "Import allowance used up."}


@pytest.mark.parametrize(
    ("reason", "expected"),
    [("sign_in_unavailable", "key_not_checked"), ("", "unavailable")],
)
async def test_the_import_screen_says_when_the_key_could_not_be_checked(
    hass: HomeAssistant, loaded_entry, reason, expected
) -> None:
    client = make_client()
    client.async_get_import_allowance.side_effect = TagHistorianUnavailableError(
        "/api/import/allowance", reason=reason, retry_after=40
    )
    with patch(CLIENT_PATH, return_value=client):
        result = await _open_import(hass, loaded_entry)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == expected


async def test_configures_screens_wait_long_enough_for_a_key_not_checked(
    hass: HomeAssistant, loaded_entry
) -> None:
    """As setup and reauthentication do: the selection's live numbers and the
    import allowance are read with DIALOG_TIMEOUT_SECONDS to answer."""
    built: list[dict] = []

    with patch(CLIENT_PATH, side_effect=_recording(built)), patch(
        SETUP_PATH, return_value=True
    ):
        result = await _open_choose(hass, loaded_entry)
        assert result["step_id"] == "select"
        result = await _open_import(hass, loaded_entry)
        assert result["step_id"] == "import_history"

    assert built == [{"answer_within": DIALOG_TIMEOUT_SECONDS}] * 2


@pytest.mark.parametrize(
    ("reason", "expected"),
    [("sign_in_unavailable", "import_key_not_checked"), ("", "import_unavailable")],
)
async def test_an_import_start_that_got_a_503_says_so_from_configure(
    hass: HomeAssistant, loaded_entry, reason, expected
) -> None:
    """Through the real action, not a patched one: the screen aborts with its key."""
    loaded_entry.runtime_data.importer.async_start = AsyncMock(
        side_effect=TagHistorianUnavailableError("/api/import", reason=reason, retry_after=40)
    )
    with patch(CLIENT_PATH, return_value=make_client()):
        result = await _open_import(hass, loaded_entry)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {CONF_ENTITIES: ["sensor.house_power"], "days": 2}
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == expected
    assert not hass.config_entries.flow.async_progress_by_handler(DOMAIN), "no reauthentication"


async def test_an_import_already_running_is_not_started_twice(
    hass: HomeAssistant, loaded_entry
) -> None:
    loaded_entry.runtime_data.importer.running = True
    with patch(CLIENT_PATH, return_value=make_client()):
        result = await _open_import(hass, loaded_entry)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "import_running"


async def test_an_import_of_nothing_is_asked_again(hass: HomeAssistant, loaded_entry) -> None:
    with patch(CLIENT_PATH, return_value=make_client()):
        result = await _open_import(hass, loaded_entry)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {CONF_ENTITIES: [], "days": 2}
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "import_nothing_selected"}


async def test_the_location_for_the_weather_is_offered_unticked_and_kept_when_ticked(
    hass: HomeAssistant, house
) -> None:
    """A location is the user's to give: the box starts empty, and only a tick sends it."""
    client = make_client()

    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": SOURCE_USER}
        )
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], CREDENTIALS
        )
        assert result["step_id"] == "select"
        defaults = {
            str(key): key.default() for key in result["data_schema"].schema
            if hasattr(key, "default") and callable(key.default)
        }
        assert defaults[CONF_SHARE_LOCATION] is False

        result = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                CONF_ENTITIES: ["sensor.house_power"],
                CONF_MIN_INTERVAL: 10,
                CONF_SHARE_LOCATION: True,
            },
        )
        result = await hass.config_entries.flow.async_configure(result["flow_id"], {})
        result = await _bring_history(hass, result)

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["options"][CONF_SHARE_LOCATION] is True
    # Choosing it proposes nothing yet: the entry's setup does (place.py).
    client.async_propose_place.assert_not_called()


async def test_the_options_flow_shows_the_location_choice_as_it_is_and_can_untick_it(
    hass: HomeAssistant, house
) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id=STUB_ACCOUNT["customerId"],
        data=CREDENTIALS,
        options={
            CONF_ENTITIES: ["sensor.house_power"],
            CONF_MIN_INTERVAL: 10,
            CONF_SHARE_LOCATION: True,
        },
    )
    entry.add_to_hass(hass)

    with patch(CLIENT_PATH, return_value=make_client()), patch(
        SETUP_PATH, return_value=True
    ):
        result = await _open_choose(hass, entry)
        defaults = {
            str(key): key.default() for key in result["data_schema"].schema
            if hasattr(key, "default") and callable(key.default)
        }
        assert defaults[CONF_SHARE_LOCATION] is True

        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            {
                CONF_ENTITIES: ["sensor.house_power"],
                CONF_MIN_INTERVAL: 10,
                CONF_SHARE_LOCATION: False,
            },
        )
        result = await hass.config_entries.options.async_configure(result["flow_id"], {})
        await hass.async_block_till_done()

    assert entry.options[CONF_SHARE_LOCATION] is False


# --------------------------------------------------------------------------
# Power sensors more often (const.CONF_FAST_POWER)
# --------------------------------------------------------------------------


def test_the_sum_counts_power_sensors_at_their_own_pace() -> None:
    """The review screen's arithmetic, by itself."""
    from custom_components.tag_historian.config_flow import power_clause
    from custom_components.tag_historian.fast_power import readings_per_day

    # Ten entities at ten seconds: 8 640 readings a day each.
    assert readings_per_day(10, 10) == 86_400
    # One of them a power sensor at two seconds: 43 200 for it, 8 640 for the other nine.
    assert readings_per_day(10, 10, power_count=1, power_interval=2) == 9 * 8_640 + 43_200
    # A minimum interval already as short changes nothing, and nothing is ever counted slower.
    assert readings_per_day(10, 2, power_count=1, power_interval=2) == 10 * 43_200
    assert readings_per_day(10, 1, power_count=1, power_interval=2) == 10 * 86_400
    assert readings_per_day(3, 10, power_count=5, power_interval=2) == 3 * 43_200

    english = words_in("en")
    assert power_clause(english, 0, asked=False) == ""
    assert power_clause(english, 1, asked=True) == ", and one every 2 seconds for the 1 power sensor,"
    assert (
        power_clause(english, 3, asked=True)
        == ", and one every 2 seconds for each of the 3 power sensors,"
    )
    assert power_clause(english, 0, asked=True).startswith(' ("Send power sensors more often" is')
    assert "changes nothing here" in power_clause(english, 0, asked=True)


async def test_review_shows_what_sending_power_sensors_more_often_costs(
    hass: HomeAssistant, house
) -> None:
    """The cost is on the screen, in the account's own numbers, before anything is sent."""
    result = await _start(hass, make_client())
    assert result["description_placeholders"]["power_interval"] == "2"

    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {
            CONF_ENTITIES: ["sensor.house_power", "sensor.phone_battery"],
            CONF_MIN_INTERVAL: 10,
            CONF_FAST_POWER: True,
        },
    )

    placeholders = result["description_placeholders"]
    # sensor.house_power is power in W: 43 200 a day at two seconds. The battery: 8 640.
    assert placeholders["readings_per_day"] == "51 840"
    assert placeholders["power_clause"] == ", and one every 2 seconds for the 1 power sensor,"
    assert placeholders["daily_limit"] == "120 000"
    assert placeholders["percent"] == "43"


async def test_the_option_is_kept_and_reaches_the_forwarder(hass: HomeAssistant, house) -> None:
    """Ticked on the way in, it is an option of the entry, and the forwarder is built with it."""
    result = await _start(hass, make_client())
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {
            CONF_ENTITIES: ["sensor.house_power", "sensor.outdoor_temperature"],
            CONF_MIN_INTERVAL: 10,
            CONF_FAST_POWER: True,
        },
    )
    with patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_configure(result["flow_id"], {})
        result = await _bring_history(hass, result)
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["options"][CONF_FAST_POWER] is True

    # And the options flow opens with it ticked.
    entry = hass.config_entries.async_entries(DOMAIN)[0]
    with patch(CLIENT_PATH, return_value=make_client()), patch(SETUP_PATH, return_value=True):
        result = await _open_choose(hass, entry)
        defaults = {
            str(key): key.default()
            for key in result["data_schema"].schema
            if hasattr(key, "default") and callable(key.default)
        }
        assert defaults[CONF_FAST_POWER] is True
        hass.config_entries.options.async_abort(result["flow_id"])


def _quota_allowing(per_day: int) -> QuotaSnapshot:
    """STUB_QUOTA with another daily readings allowance."""
    return dataclasses.replace(STUB_QUOTA, measurements_per_day_limit=per_day)


async def test_review_says_plainly_when_power_sensors_more_often_does_not_fit(
    hass: HomeAssistant, house
) -> None:
    """Above the plan's daily allowance the box cannot take effect, and the screen says so.

    sensor.house_power at two seconds is 43 200 a day, the other two at ten
    seconds 8 640 each: 60 480 at most, against a plan that allows 55 000.
    """
    result = await _start(hass, make_client(quota=_quota_allowing(55_000)))
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {
            CONF_ENTITIES: [
                "sensor.house_power",
                "sensor.phone_battery",
                "sensor.outdoor_temperature",
            ],
            CONF_MIN_INTERVAL: 10,
            CONF_FAST_POWER: True,
        },
    )

    assert result["step_id"] == "review"
    placeholders = result["description_placeholders"]
    # The sum shown is the one that will be sent: everything at ten seconds.
    assert placeholders["readings_per_day"] == "25 920"
    assert placeholders["percent"] == "47"
    assert placeholders["power_clause"] == ""
    note = placeholders["fast_power_note"]
    assert (
        "At 2 seconds these sensors could send up to 60 480 readings a day; "
        "your plan allows 55 000." in note
    )
    assert "the box is saved unticked" in note
    assert "untick some entities under Configure and tick the box again." in note

    with patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_configure(result["flow_id"], {})
        result = await _bring_history(hass, result)
        await hass.async_block_till_done()

    assert result["type"] is FlowResultType.CREATE_ENTRY
    # What is saved is what the screen said would happen.
    assert result["options"][CONF_FAST_POWER] is False


async def test_review_counts_the_power_sensors_when_they_fit_exactly(
    hass: HomeAssistant, house
) -> None:
    """At the allowance to the reading it fits, and the share is shown as before."""
    result = await _start(hass, make_client(quota=_quota_allowing(43_200 + 8_640)))
    result = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {
            CONF_ENTITIES: ["sensor.house_power", "sensor.phone_battery"],
            CONF_MIN_INTERVAL: 10,
            CONF_FAST_POWER: True,
        },
    )

    placeholders = result["description_placeholders"]
    assert placeholders["readings_per_day"] == "51 840"
    assert placeholders["percent"] == "100"
    assert placeholders["power_clause"] == ", and one every 2 seconds for the 1 power sensor,"
    assert placeholders["fast_power_note"] == ""

    with patch(SETUP_PATH, return_value=True):
        result = await hass.config_entries.flow.async_configure(result["flow_id"], {})
        result = await _bring_history(hass, result)
        await hass.async_block_till_done()
    assert result["options"][CONF_FAST_POWER] is True


async def test_the_options_flow_keeps_the_rule_too(hass: HomeAssistant, house) -> None:
    """Configure does the same sum: a selection grown past the allowance saves the box off."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        data=CREDENTIALS,
        options={
            CONF_ENTITIES: ["sensor.house_power"],
            CONF_MIN_INTERVAL: 10,
            CONF_FAST_POWER: True,
        },
    )
    entry.add_to_hass(hass)
    client = make_client(quota=_quota_allowing(55_000))
    with patch(CLIENT_PATH, return_value=client), patch(SETUP_PATH, return_value=True):
        result = await _open_choose(hass, entry)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"],
            {
                CONF_ENTITIES: [
                    "sensor.house_power",
                    "sensor.phone_battery",
                    "sensor.outdoor_temperature",
                ],
                CONF_MIN_INTERVAL: 10,
                CONF_FAST_POWER: True,
            },
        )
        assert "60 480" in result["description_placeholders"]["fast_power_note"]
        result = await hass.config_entries.options.async_configure(result["flow_id"], {})
        await hass.async_block_till_done()

    assert entry.options[CONF_FAST_POWER] is False


def test_the_sum_fits_only_inside_the_allowance() -> None:
    """FastPowerSum.fits, by itself: the boundary, a box that changes nothing, a missing limit."""
    from custom_components.tag_historian.fast_power import FastPowerSum

    # One power sensor and nine others at ten seconds: 120 960 at most.
    assert FastPowerSum(10, 10, 1, 120_960).fits
    assert not FastPowerSum(10, 10, 1, 120_959).fits
    # Nothing it would send faster: nothing about it can fail to fit, even over the limit.
    assert FastPowerSum(10, 10, 0, 1).fits
    # A limit the account did not state is not a plan to fit in.
    assert not FastPowerSum(1, 10, 1, 0).fits
    assert FastPowerSum(10, 10, 1, 1).normal == 86_400
    assert FastPowerSum(10, 10, 1, 1).fast == 120_960


# The Connect screen is where somebody who installed the integration from the
# Marketplace before they had an account finds out they need one. It used to
# say only "create one in the Tag Historian dashboard", with no way there.


async def test_the_connect_screen_offers_the_sign_up_form_marked_as_from_the_integration(
    hass: HomeAssistant,
) -> None:
    result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": SOURCE_USER})

    assert result["step_id"] == "user"
    assert result["description_placeholders"] == {"signup_url": SIGNUP_URL}
    assert SIGNUP_URL == "https://taghistorian.com/?from=hacs#signup"


@pytest.mark.parametrize(
    ("language", "expected"),
    [
        ("en", "https://taghistorian.com/?from=hacs#signup"),
        ("sv", "https://taghistorian.com/sv?from=hacs#signup"),
        ("de", "https://taghistorian.com/de?from=hacs#signup"),
        ("es", "https://taghistorian.com/es?from=hacs#signup"),
        ("fr", "https://taghistorian.com/fr?from=hacs#signup"),
        # Home Assistant's two Portuguese codes; the website's Portuguese is Brazilian.
        ("pt-BR", "https://taghistorian.com/pt?from=hacs#signup"),
        ("pt", "https://taghistorian.com/pt?from=hacs#signup"),
        # A language the website does not have: its English page.
        ("nl", "https://taghistorian.com/?from=hacs#signup"),
        (None, "https://taghistorian.com/?from=hacs#signup"),
    ],
)
def test_the_sign_up_form_is_the_websites_page_in_home_assistants_language(
    language: str | None, expected: str
) -> None:
    assert signup_url(language) == expected


async def test_the_connect_screen_follows_the_language_home_assistant_is_set_to(
    hass: HomeAssistant,
) -> None:
    await hass.config.async_update(language="de")

    result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": SOURCE_USER})

    assert result["description_placeholders"]["signup_url"] == (
        "https://taghistorian.com/de?from=hacs#signup"
    )


def test_no_translation_carries_a_url_of_its_own() -> None:
    """hassfest refuses a URL in a translation string; the sign-up link is a placeholder."""
    url = re.compile(r"(?:https?://|www\.)", re.IGNORECASE)
    for path in sorted(TRANSLATIONS_DIR.glob("*.json")):
        text = path.read_text(encoding="utf-8")
        assert not url.search(text), f"{path.name} has a URL; hand it over as a placeholder"
        description = json.loads(text)["config"]["step"]["user"]["description"]
        assert "{signup_url}" in description, f"{path.name}: the Connect screen offers sign-up"



# The word for "the key" in each language, so the step after the sign-up sentence
# cannot be read as "create an account".
_KEY_AFTER_SIGNUP = {
    "en.json": "Create the key",
    "sv.json": "Skapa nyckeln",
    "de.json": "Erstellen Sie den Schlüssel",
    "es.json": "Crea la clave",
    "fr.json": "Créez la clé",
    "pt.json": "Crie a chave",
    "pt-BR.json": "Crie a chave",
}


def test_the_step_after_sign_up_names_the_key_not_a_pronoun() -> None:
    paths = sorted(TRANSLATIONS_DIR.glob("*.json"))
    assert {p.name for p in paths} == set(_KEY_AFTER_SIGNUP)
    for path in paths:
        description = json.loads(path.read_text(encoding="utf-8"))["config"]["step"]["user"][
            "description"
        ]
        after = description.split("{signup_url}", 1)[1].lstrip(". ")
        assert after.startswith(_KEY_AFTER_SIGNUP[path.name]), (
            f"{path.name}: right after the sign-up sentence, say which thing to create"
        )
