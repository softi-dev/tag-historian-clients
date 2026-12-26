"""Shared fixtures.

``enable_custom_integrations`` is what makes Home Assistant look in
``custom_components/`` at all; without it every test that sets up an entry
fails with "integration not found", which reads like a packaging problem
rather than a missing fixture.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
import pytest_socket
import yaml
from homeassistant.core import HomeAssistant, State
from homeassistant.setup import async_setup_component

from custom_components.tag_historian.api import (
    AliveAnswer,
    ImportAllowance,
    LineageOutcome,
    LineageResult,
    QuotaSnapshot,
)
from custom_components.tag_historian.const import DOMAIN
from custom_components.tag_historian.words import CATEGORY, Words

TRANSLATIONS_DIR = (
    Path(__file__).resolve().parent.parent / "custom_components" / "tag_historian" / "translations"
)


def words_in(language: str) -> Words:
    """The words the integration puts together itself (words.py), read straight from one file.

    For the tests of the functions that take them. What Home Assistant itself
    serves from these files, and in which language, is tests/test_translations.py.
    """
    common = json.loads((TRANSLATIONS_DIR / f"{language}.json").read_text(encoding="utf-8"))[
        CATEGORY
    ]
    return Words(
        language, {f"component.{DOMAIN}.{CATEGORY}.{key}": text for key, text in common.items()}
    )


pytest_plugins = "pytest_homeassistant_custom_component"


if sys.platform == "win32":
    # Let the suite run on Windows, where CI does not but the author does.
    #
    # pytest-homeassistant-custom-component blocks sockets with
    # allow_unix_socket=True. On Linux that still permits the AF_UNIX
    # socketpair asyncio creates for its own self-pipe. Windows has no AF_UNIX
    # socketpair, so ProactorEventLoop falls back to an AF_INET pair and the
    # guard fires while the event loop is being built - before any test body
    # runs, with an error that looks nothing like its cause.
    #
    # There is no hook ordering that fits: their call happens inside the same
    # pytest_runtest_setup chain that resolves fixtures, so "after them but
    # before the fixtures" is not a position a hook can occupy. Neutralising
    # the call is the remaining option.
    #
    # What this costs: on Windows a test that reached for the real network
    # would not be caught here. CI runs ubuntu-latest, where the guard stays
    # on, so nothing merges without that check having run.
    pytest_socket.disable_socket = lambda **_kwargs: None

    # And the same story one layer down: aiodns, which aiohttp's resolver
    # pulls in, refuses to run on a ProactorEventLoop at all. Home Assistant's
    # own policy subclasses the platform default, so pointing its loop factory
    # at the selector loop is the one-line equivalent of what Home Assistant
    # would be doing anyway if it supported Windows.
    asyncio.DefaultEventLoopPolicy._loop_factory = asyncio.SelectorEventLoop

# Deliberately NOT the numbers from any real plan. These are a stubbed API
# response, and if a test ever passes only because the fixture happens to match
# production quotas, that test is asserting the wrong thing.
STUB_QUOTA = QuotaSnapshot(
    tag_limit=12,
    current_tag_count=2,
    measurements_per_day_limit=120000,
    measurements_today=1234,
    storage_limit_bytes=1_000_000,
    current_storage_bytes=1000,
)

# The import allowance, likewise a stub: total = readings_per_day x window_days
# only because that is how the API computes it, not because these are a plan.
STUB_ALLOWANCE = ImportAllowance(
    total=360,
    used=60,
    remaining=300,
    readings_per_day=120,
    window_days=3,
)

STUB_ACCOUNT = {
    "customerId": "11111111-2222-3333-4444-555555555555",
    "name": "Test House",
    "isActive": True,
    "emailVerified": True,
}


@pytest.fixture(autouse=True)
def auto_enable_custom_integrations(enable_custom_integrations):
    """Load custom_components/ for every test in this suite."""
    yield


class RecordedState(State):
    """A state as the recorder hands it back, for the stand-ins of history.py.

    The recorder's ``LazyState`` is a ``State`` whose ``__init__`` never runs
    ``State.__init__``, so it has no ``domain`` or ``object_id``. A stand-in
    built from plain ``State`` objects let the import and the backfill read
    ``state.domain`` for months, and both stopped on the first recorded state
    of every real installation (tests/test_history.py holds the real one).
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        for name in ("domain", "object_id"):
            with contextlib.suppress(AttributeError):
                delattr(self, name)


def without_statistics(monkeypatch) -> None:
    """A recorder that holds no long-term statistics, for tests about the readings.

    The tests that stand in for the recorder's states (history.py) start
    imports the way the action does - statistics first - and their entities
    then have none: the statistics phase passes over them, and the readings
    are what the test is about. tests/test_statistics_import.py is the phase.
    """

    async def _none(hass, statistic_ids) -> dict:
        return {}

    monkeypatch.setattr("custom_components.tag_historian.statistics.async_metadata", _none)


def make_client(
    account: dict | None = None,
    quota: QuotaSnapshot | None = None,
    tags: set[str] | None = None,
) -> AsyncMock:
    """A stand-in for TagHistorianClient with everything wired to succeed."""
    client = AsyncMock()
    # A Tag Historian without the endpoint (unusual.py): the tests of it say otherwise.
    client.async_get_unusual_now.return_value = None
    # And without the finished runs (runs.py): likewise.
    client.async_get_finished_runs.return_value = None
    client.async_validate.return_value = STUB_ACCOUNT if account is None else account
    client.async_get_quota.return_value = STUB_QUOTA if quota is None else quota
    client.async_get_tag_names.return_value = set() if tags is None else tags
    client.async_get_import_allowance.return_value = STUB_ALLOWANCE
    client.async_get_newest_readings.return_value = {}
    client.async_get_tag_index.return_value = {name: name for name in tags or ()}
    # Nobody has built a production line (sign_of_life.py).
    client.async_say_alive.return_value = AliveAnswer(900, None)
    # Every mark of loss is taken (loss.py).
    client.async_mark_lost.return_value = set()
    client.async_get_last_readings.return_value = {}
    client.async_rename_tag.return_value = LineageResult(LineageOutcome.DONE)
    client.async_merge_tags.return_value = LineageResult(LineageOutcome.DONE)
    return client


async def readme_automation(hass: HomeAssistant, heading: str) -> list[dict]:
    """Run the first automation under a heading of the README, exactly as it is written there.

    Returns the list what it sends to the phone lands in.
    """
    readme = (Path(__file__).parent.parent / "README.md").read_text(encoding="utf-8")
    example = readme.split(heading, 1)[1].split("```yaml", 1)[1].split("```", 1)[0]
    told: list[dict] = []

    async def _tell(call) -> None:
        told.append(dict(call.data))

    hass.services.async_register("notify", "mobile_app_your_phone", _tell)
    # Home Assistant copies its own blueprints into the configuration folder
    # when automations are set up; the tests' folder is not theirs to write.
    with patch("homeassistant.components.blueprint.models.DomainBlueprints.async_populate"):
        assert await async_setup_component(hass, "automation", yaml.safe_load(example))
        await hass.async_block_till_done()
    return told
