"""The Tag Historian integration.

Six loops share one HTTP client:

    push    - async_track_state_change_event on exactly the selected entities,
              buffered, flushed to POST /api/v2/write; the buffer is saved
              across a restart, and gaps are read back from the recorder
              (see forwarder.py)
    poll    - a 15-minute DataUpdateCoordinator over GET /api/usage/limits,
              which is where every quota number the UI shows comes from
              (see coordinator.py)
    import  - the history Home Assistant already has of the selected
              entities: its long-term statistics to POST /api/import/{id}/hours,
              then the recorder's readings to POST /api/import/{id}/readings
              (see importer.py). Started by the setup of a new entry when
              its last screen says so, by the repair card that offers it to
              an older entry, from the options dialog, or by the
              tag_historian.import_history action
    unusual - a ten-minute poll of GET /api/alerts/unusual/now, started by the
              binary_sensor platform and never waited for: how each tag's
              latest finished hour lay against its normal range, shown as
              a binary sensor per entity (see unusual.py, binary_sensor.py)
    runs    - a five-minute poll of GET /api/runs/finished, started by the
              event platform and never waited for: the runs that finished of
              the account's loads and power machines, each fired once as an
              event on an entity of its own (see runs.py, event.py)
    life    - POST /api/sources/alive once a minute while nothing goes out,
              where the account has a production line: that this Home
              Assistant is there, so that a line that stands still is not
              taken for one that has lost its network (see sign_of_life.py);
              and the mark that a device such a line goes by is gone (loss.py)

and one listener, for the whole integration rather than any one entry: the
entity registry, so an entity renamed in Home Assistant is followed rather than
silently dropped (see renames.py). Whatever sends follows it: a renamed
entity's readings - live, held, read back or imported - go into the tag its
history is in.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import voluptuous as vol
from homeassistant.config_entries import ConfigEntry, ConfigEntryState
from homeassistant.const import ATTR_ENTITY_ID, Platform
from homeassistant.core import HomeAssistant, ServiceCall, callback
from homeassistant.exceptions import (
    ConfigEntryNotReady,
    HomeAssistantError,
    ServiceValidationError,
)
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.storage import Store
from homeassistant.helpers.typing import ConfigType
from homeassistant.util import dt as dt_util

from . import history
from .api import (
    TagHistorianAnsweredError,
    TagHistorianAuthError,
    TagHistorianBusyError,
    TagHistorianClient,
    TagHistorianConnectionError,
    TagHistorianError,
    TagHistorianImportRefused,
    TagHistorianPermissionError,
    TagHistorianServerError,
    TagHistorianUnavailableError,
)
from .const import (
    ATTR_CONFIG_ENTRY_ID,
    ATTR_DAYS,
    ATTR_STATISTICS,
    CONF_API_KEY,
    CONF_ENTITIES,
    CONF_FAST_POWER,
    CONF_HOST,
    CONF_IMPORT_ON_SETUP,
    CONF_MIN_INTERVAL,
    CONF_SHARE_LOCATION,
    DEFAULT_MIN_INTERVAL_SECONDS,
    DOMAIN,
    LOGGER,
    MAX_IMPORT_DAYS,
    SERVICE_IMPORT_HISTORY,
    STORAGE_KEY_FORWARDER,
    STORAGE_KEY_IMPORT,
    STORAGE_KEY_RUNS,
    STORAGE_VERSION,
)
from .coordinator import QuotaCoordinator
from .fast_power import FastPowerGuard, async_clear_fast_power_issue
from .forwarder import ForwarderStats, StateForwarder
from .importer import STOP_HOURS_UNSUPPORTED, HistoryImporter, ImportAlreadyRunning
from .place import async_propose_place, async_propose_time_zone
from .renames import (
    async_clear_renamed_issues,
    async_resume,
    async_setup_rename_tracking,
    own_tag_since,
    send_as,
)
from .repairs import (
    async_clear_bring_years_issue,
    async_clear_daily_quota_issue,
    async_clear_not_reached_issue,
    async_clear_write_issues,
    async_maybe_raise_not_reached_issue,
    async_raise_bring_years_issue,
)
from .replacements import async_forget_replacements, async_start_replacement_watch
from .sign_of_life import SignOfLife
from .words import async_load_words

PLATFORMS: list[Platform] = [Platform.BINARY_SENSOR, Platform.EVENT, Platform.SENSOR]

# Not the numbers that were asked for, but an answer: Tag Historian, or what
# stands in front of it, was reached and did not refuse the key.
ANSWERED = (
    TagHistorianAnsweredError,
    TagHistorianBusyError,
    TagHistorianPermissionError,
    TagHistorianServerError,
    TagHistorianUnavailableError,
)

# Set up from the UI only; async_setup below exists for the import action and
# the rename listener, and hassfest wants an integration that has one to say
# what YAML it takes.
CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)

IMPORT_HISTORY_SCHEMA = vol.Schema(
    {
        vol.Optional(ATTR_CONFIG_ENTRY_ID): cv.string,
        vol.Optional(ATTR_ENTITY_ID): cv.entity_ids,
        vol.Optional(ATTR_DAYS): vol.All(vol.Coerce(int), vol.Range(min=1, max=MAX_IMPORT_DAYS)),
        vol.Optional(ATTR_STATISTICS, default=True): cv.boolean,
    }
)


@dataclass
class TagHistorianData:
    """Everything one config entry owns while it is loaded."""

    client: TagHistorianClient
    coordinator: QuotaCoordinator
    forwarder: StateForwarder
    importer: HistoryImporter


type TagHistorianConfigEntry = ConfigEntry[TagHistorianData]


def async_get_stats(hass: HomeAssistant, entry_id: str) -> ForwarderStats:
    """The delivery counters for this entry, outliving any one forwarder.

    A reload builds a new forwarder, and an options change or the tag-quota
    repair flow triggers one. Counters kept on the forwarder went back to zero
    there, so "readings dropped" silently reset at the exact moment somebody
    was fixing the thing that had been dropping them. These live beside the
    entry instead; what was dropped is saved with the buffer too, and survives
    a Home Assistant restart.
    """
    return hass.data.setdefault(DOMAIN, {}).setdefault(entry_id, ForwarderStats())


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Once per Home Assistant run: the integration's actions, and the rename listener.

    Both here rather than per entry, because an entry is not always loaded
    when they are needed. The action exists - and can say what is wrong -
    while no entry is loaded. And a rename can happen at any time: each
    handled rename changes the options and so reloads the entry, and an entry
    waits for a new key when its own is refused; a listener that came and went with
    the entry missed every rename made in those windows - the second entity of
    a device being renamed, typically - and that entity's readings stopped
    without a word (renames.py).
    """

    async def _async_import_history(call: ServiceCall) -> None:
        entry = _resolve_entry(hass, call.data.get(ATTR_CONFIG_ENTRY_ID))
        selected = list(entry.options.get(CONF_ENTITIES, []))
        entity_ids = list(call.data.get(ATTR_ENTITY_ID) or selected)
        not_selected = [entity_id for entity_id in entity_ids if entity_id not in selected]
        if not_selected:
            raise ServiceValidationError(
                translation_domain=DOMAIN,
                translation_key="not_selected",
                translation_placeholders={"entities": ", ".join(not_selected)},
            )
        if not entity_ids:
            raise ServiceValidationError(
                translation_domain=DOMAIN, translation_key="nothing_selected"
            )
        await async_start_import(
            hass,
            entry,
            entity_ids,
            call.data.get(ATTR_DAYS),
            statistics=call.data.get(ATTR_STATISTICS, True),
        )

    hass.services.async_register(
        DOMAIN, SERVICE_IMPORT_HISTORY, _async_import_history, schema=IMPORT_HISTORY_SCHEMA
    )
    async_setup_rename_tracking(hass)
    return True


def _resolve_entry(hass: HomeAssistant, entry_id: str | None) -> TagHistorianConfigEntry:
    loaded = [
        entry
        for entry in hass.config_entries.async_entries(DOMAIN)
        if entry.state is ConfigEntryState.LOADED
    ]
    if entry_id is not None:
        for entry in loaded:
            if entry.entry_id == entry_id:
                return entry
        raise ServiceValidationError(
            translation_domain=DOMAIN, translation_key="entry_not_loaded"
        )
    if len(loaded) == 1:
        return loaded[0]
    raise ServiceValidationError(
        translation_domain=DOMAIN,
        translation_key="entry_ambiguous" if loaded else "entry_not_loaded",
    )


async def async_start_import(
    hass: HomeAssistant,
    entry: TagHistorianConfigEntry,
    entity_ids: list[str],
    days: int | None,
    *,
    statistics: bool = True,
) -> None:
    """Start a history import, or say in the user's language why it cannot start.

    Shared by the action, the options dialog and the repair card, so all
    three refuse for the same reasons in the same words. ``statistics``
    brings Home Assistant's long-term statistics first, as every door does
    unless told otherwise.
    """
    if not history.recorder_ready(hass):
        raise ServiceValidationError(translation_domain=DOMAIN, translation_key="no_recorder")
    try:
        await entry.runtime_data.importer.async_start(entity_ids, days, statistics=statistics)
    except ImportAlreadyRunning as err:
        raise ServiceValidationError(
            translation_domain=DOMAIN, translation_key="import_running"
        ) from err
    except TagHistorianImportRefused as err:
        raise HomeAssistantError(
            translation_domain=DOMAIN,
            translation_key="import_refused",
            translation_placeholders={"message": err.message},
        ) from err
    except TagHistorianAuthError as err:
        entry.async_start_reauth(hass)
        raise HomeAssistantError(
            translation_domain=DOMAIN, translation_key="key_rejected"
        ) from err
    except TagHistorianUnavailableError as err:
        # A 503: something answered, so it is never "could not reach", and
        # never the reauthentication a rejected key gets. When Tag Historian
        # could not check the key just now, that is what is said; any other
        # 503 is that it could not start the import just now.
        raise HomeAssistantError(
            translation_domain=DOMAIN,
            translation_key=(
                "import_key_not_checked" if err.key_not_checked else "import_unavailable"
            ),
        ) from err
    except TagHistorianConnectionError as err:
        raise HomeAssistantError(
            translation_domain=DOMAIN, translation_key="import_cannot_connect"
        ) from err
    if statistics:
        # The card that offers this is answered, whichever door it came by.
        async_clear_bring_years_issue(hass, entry)


async def async_setup_entry(
    hass: HomeAssistant, entry: TagHistorianConfigEntry
) -> bool:
    """Set up one Tag Historian account."""
    # Reload on an options change so the new selection is what gets subscribed
    # to. OptionsFlowWithReload would replace this listener, but it only exists
    # from 2025.8 and hacs.json claims a lower floor - see the README.
    #
    # FIRST, before anything is awaited. A rename arriving while this setup is
    # under way changes the options (renames.py); registered at the end, the
    # listener missed a change made after the forwarder below was built, which
    # then ran on to the next reload subscribed to an id that no longer exists.
    # Registered here, the change queues a reload, which waits for this setup
    # to finish. A setup that fails runs the unload callbacks, this one too.
    # The saved buffer and the saved import are read further down, so this
    # setup awaits more than it did when that was found, not less.
    entry.async_on_unload(entry.add_update_listener(_async_options_updated))

    # The repair cards raised from here on carry a few words that are put
    # together in Python, in Home Assistant's language (words.py). Loaded now,
    # so that the callbacks raising them have nothing to wait for.
    await async_load_words(hass)

    client = TagHistorianClient(
        async_get_clientsession(hass), entry.data[CONF_HOST], entry.data[CONF_API_KEY]
    )

    coordinator = QuotaCoordinator(hass, entry, client)

    # ONE reading of the options, for the forwarder and the importer both. A
    # rename landing during the awaits below replaces entry.options and queues
    # the reload that takes it up; meanwhile the two must not see different
    # selections, or send the same entity to different tags.
    options = entry.options
    selected = list(options.get(CONF_ENTITIES, []))
    renamed = send_as(options)
    min_interval = int(options.get(CONF_MIN_INTERVAL, DEFAULT_MIN_INTERVAL_SECONDS))
    forwarder = StateForwarder(
        hass,
        entry,
        client,
        selected,
        min_interval,
        async_get_stats(hass, entry.entry_id),
        store=_store(hass, STORAGE_KEY_FORWARDER, entry),
        send_as=renamed,
    )
    # What the last run saved - its undelivered readings and how far Tag
    # Historian had acknowledged each entity - goes back in before anything
    # new arrives: under each entity's id as it is now, for one renamed since,
    # and bound for the tag it sends to now. And it listens before Tag
    # Historian is asked anything, so a slow or dead connection costs nothing.
    await forwarder.async_restore()
    # Power sensors more often, when asked for and only while the sum fits the
    # plan's daily readings allowance (fast_power.py). Before it listens: until
    # the plan has been read, by what the last run knew of it, so that a start
    # during an outage does not thin them out to the minimum interval.
    guard: FastPowerGuard | None = None
    if options.get(CONF_FAST_POWER, False):
        guard = FastPowerGuard(hass, entry, forwarder, coordinator, selected, min_interval)
        guard.async_check()
    forwarder.async_listen()
    try:
        return await _async_set_up_the_rest(
            hass,
            entry,
            client,
            coordinator,
            forwarder,
            guard,
            options,
            selected,
            renamed,
            min_interval,
        )
    except BaseException:
        # Nobody will unload an entry that did not set up.
        await forwarder.async_put_back()
        raise


async def _async_set_up_the_rest(
    hass: HomeAssistant,
    entry: TagHistorianConfigEntry,
    client: TagHistorianClient,
    coordinator: QuotaCoordinator,
    forwarder: StateForwarder,
    guard: FastPowerGuard | None,
    options: Mapping[str, Any],
    selected: list[str],
    renamed: dict[str, str],
    min_interval: int,
) -> bool:
    """Everything that comes after the forwarder has begun to listen."""
    reached = True
    answered = True
    try:
        # Raises ConfigEntryAuthFailed on a revoked key: Home Assistant then
        # shows its reauth card, and nothing can be sent until it is answered.
        await coordinator.async_config_entry_first_refresh()
    except ConfigEntryNotReady as err:
        cause = getattr(coordinator.last_exception, "__cause__", None)
        if not isinstance(cause, TagHistorianConnectionError):
            raise
        # Not reachable yet - a power cut, a router slower than this machine.
        # Waiting out a setup retry, as this did, is a stretch nobody listens
        # through; the entry is loaded instead and buffers, and what needs an
        # answer is done at the first one (_when_reached).
        reached = False
        answered = isinstance(cause, ANSWERED)
        forwarder.stats.last_error = str(cause)
        LOGGER.warning(
            "Tag Historian cannot %s yet (%s); readings are held and sent once it can",
            "say what the plan has room for" if answered else "be reached",
            err.__cause__ or cause,
        )

    # The guard sets the forwarder's power interval now, before the catch-up is
    # read back, and again whenever the plan or the states change. An entry
    # from before the option has none and keeps one interval for everything.
    if guard is not None:
        entry.async_on_unload(guard.async_start())
    else:
        async_clear_fast_power_issue(hass, entry)
    if answered:
        # It was reached and did not refuse the key, which is what this waits
        # for. Whether it takes readings, the write path finds out.
        forwarder.async_start()

    @callback
    def _room_for_tags() -> None:
        """A larger plan, a tag deleted: what was refused a tag gives its present state again."""
        if coordinator.last_update_success and coordinator.data.tags_available > 0:
            forwarder.async_room()

    entry.async_on_unload(coordinator.async_add_listener(_room_for_tags))
    # A larger plan again, for the readings a spent allowance holds back.
    coordinator.on_answer = forwarder.async_quota_read
    # Its card has a time on it, which the next run knows nothing of. That one raises its own.
    entry.async_on_unload(lambda: async_clear_daily_quota_issue(hass, entry))

    # That this Home Assistant is there while nothing changes, so that a
    # production line that stands still is not taken for one that has lost its
    # network (sign_of_life.py). It has the forwarder send it, and waits for as
    # long as that has anything of its own to do.
    entry.async_on_unload(SignOfLife(hass, entry, forwarder, selected).async_start())
    # NOT entry.async_on_unload(forwarder.async_shutdown). See
    # async_unload_entry below: the on-unload callbacks run AFTER Home
    # Assistant has begun cancelling the entry's background tasks, and one of
    # those tasks is the flush that may have a batch on the wire. The stop
    # path has the same hazard one layer up and its own answer - a shutdown
    # job, registered in StateForwarder.async_listen.

    # The importer asks the forwarder where each entity's live part begins, so
    # it never imports a reading the forwarder is still going to deliver, and
    # sends a renamed entity's history into the tag the forwarder sends its
    # readings to.
    importer = HistoryImporter(
        hass,
        entry,
        client,
        _store(hass, STORAGE_KEY_IMPORT, entry),
        min_interval,
        forwarder.history_boundary,
        send_as=renamed,
        selected=selected,
        own_tag_since=own_tag_since(options),
    )

    entry.runtime_data = TagHistorianData(client, coordinator, forwarder, importer)

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    # Where the last import got to. It carries on below.
    await importer.async_read()
    if reached:
        await _async_when_reached(hass, entry, options)
        return True

    started = False
    since = dt_util.utcnow()

    @callback
    def _start() -> None:
        if forwarder.holding:
            forwarder.async_start()
        async_clear_not_reached_issue(hass, entry)

    @callback
    def _quota_failed(err: TagHistorianError) -> None:
        if not forwarder.holding:
            return
        if isinstance(err, ANSWERED):
            _start()
            return
        async_maybe_raise_not_reached_issue(
            hass, entry, (dt_util.utcnow() - since).total_seconds()
        )

    @callback
    def _quota_answered() -> None:
        nonlocal started
        if started or not coordinator.last_update_success:
            return
        started = True
        # First, so that the power sensors' interval is known when it reads
        # the gap back: the guard above listened before this did.
        _start()
        entry.async_create_background_task(
            hass, _async_when_reached(hass, entry, options), f"{DOMAIN} reached"
        )

    coordinator.on_failure = _quota_failed
    entry.async_on_unload(coordinator.async_add_listener(_quota_answered))
    entry.async_on_unload(lambda: async_clear_not_reached_issue(hass, entry))
    return True


async def _async_when_reached(
    hass: HomeAssistant, entry: TagHistorianConfigEntry, options: Mapping[str, Any]
) -> None:
    """What only makes sense once Tag Historian has answered: at setup, or at the first answer after it."""
    client = entry.runtime_data.client

    # An import that was running when Home Assistant stopped, or when this
    # entry was reloaded - by a rename, too - carries on.
    await entry.runtime_data.importer.async_carry_on()

    # Every rename waiting to be settled - just made, which is what this
    # reload is for; made while the entry was not loaded; or left from before
    # a restart or an unreachable API - is taken up: a card, or the request to
    # rename the tag in Tag Historian (renames.py).
    async_resume(hass, entry)

    # A sent entity that is gone, and the one new entity that looks like its
    # successor: offered on a repair card, nothing done until it is answered
    # (replacements.py).
    entry.async_on_unload(await async_start_replacement_watch(hass, entry))

    # The approximate location for the account's outdoor weather, only when
    # the user ticked it (place.py). In the background: nothing waits on it,
    # and an API that does not answer must not hold up the readings.
    if options.get(CONF_SHARE_LOCATION, False):
        entry.async_create_background_task(
            hass, async_propose_place(hass, client), f"{DOMAIN} propose place"
        )
    # The time zone, at every setup, and taken by Tag Historian only if the
    # account has no zone yet (place.py). A new entry's last screen says so;
    # an entry set up before that screen proposes it from its first load after
    # the update, which the README's upgrade paragraph says, and the repair
    # card says it is proposed at every start.
    entry.async_create_background_task(
        hass, async_propose_time_zone(hass, client), f"{DOMAIN} propose time zone"
    )

    _async_bring_years(hass, entry, options)


def _async_bring_years(
    hass: HomeAssistant, entry: TagHistorianConfigEntry, options: Mapping[str, Any]
) -> None:
    """The history Home Assistant already has: brought now, offered, or neither.

    * A new entry whose last setup screen was left ticked
      (CONF_IMPORT_ON_SETUP) starts the import - statistics, then readings -
      for everything it keeps history for, in the background.
    * An entry set up before that screen existed has no such option, and is
      offered the same on a repair card instead.
    * Unticked: nothing; the options dialog and the action are still there.
    * Whichever it was, an import that met a Tag Historian that could not take
      the statistics yet brought none of them: they are offered on the card
      from then on, rather than started anew at every restart against a Tag
      Historian that may still not take them.

    Each only until the statistics have been brought once
    (``statistics_started_at``, kept from one import to the next), and never
    while an import is running - one carried on after a restart, say.
    """
    importer = entry.runtime_data.importer
    progress = importer.progress
    if importer.running or progress.statistics_started_at:
        return
    if not history.recorder_ready(hass):
        return
    if CONF_IMPORT_ON_SETUP not in options or (
        progress.statistics_stop_reason == STOP_HOURS_UNSUPPORTED
    ):
        async_raise_bring_years_issue(hass, entry)
        return
    if not options[CONF_IMPORT_ON_SETUP]:
        return

    selected = list(options.get(CONF_ENTITIES, []))

    async def _start() -> None:
        try:
            await async_start_import(hass, entry, selected, None, statistics=True)
        except HomeAssistantError as err:
            # Nothing was started, so the next setup asks again.
            LOGGER.warning(
                "Tag Historian could not start bringing the history Home Assistant already has "
                "(%s); it tries again the next time it is set up",
                err.translation_key or err,
            )

    entry.async_create_background_task(hass, _start(), f"{DOMAIN} bring the years")


def _store(hass: HomeAssistant, key: str, entry: ConfigEntry) -> Store[dict[str, Any]]:
    return Store(hass, STORAGE_VERSION, key.format(entry_id=entry.entry_id))


async def _async_options_updated(
    hass: HomeAssistant, entry: TagHistorianConfigEntry
) -> None:
    await hass.config_entries.async_reload(entry.entry_id)


async def async_unload_entry(
    hass: HomeAssistant, entry: TagHistorianConfigEntry
) -> bool:
    """Unload one account, and save the buffer on the way out.

    The forwarder is shut down HERE rather than through
    ``entry.async_on_unload``, and the ordering is the reason. Home Assistant's
    unload does three things in this sequence:

        1. await this function;
        2. run the ``async_on_unload`` callbacks;
        3. cancel the entry's background tasks and wait for them.

    A flush with a batch already on the wire is one of those background tasks.
    Shutting down at step 2 meant step 3 cancelled the request out from under a
    batch that had already left the queue: on every options change and every
    tag-quota repair, the readings in that batch vanished and no counter moved,
    while the README promised that could not happen. At step 1 nothing has been
    cancelled yet, so ``async_shutdown`` can wait for the write - and what it
    still cannot deliver, it saves.

    Order within this function matters too: the platforms go first, so a
    failed unload leaves a forwarder that is still running rather than one that
    has been stopped and emptied under a loaded entry. A running history
    import is stopped, not ended: its place is saved, and the next load
    carries on from it.
    """
    unloaded = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unloaded:
        await entry.runtime_data.importer.async_stop()
        await entry.runtime_data.forwarder.async_shutdown()
    return unloaded


async def async_remove_entry(
    hass: HomeAssistant, entry: TagHistorianConfigEntry
) -> None:
    """Clear what this entry left behind: repair issues, and its saved state.

    An issue whose config entry no longer exists cannot be fixed and cannot be
    dismissed by fixing it, so removing the entry has to remove them too. The
    saved buffer and import progress belong to an account that is no longer
    set up here; a re-added account must not send them. Which
    finished runs were fired goes too: a re-added account starts from now.
    """
    async_clear_write_issues(hass, entry)
    async_clear_renamed_issues(hass, entry)
    async_clear_bring_years_issue(hass, entry)
    async_clear_fast_power_issue(hass, entry)
    await async_forget_replacements(hass, entry)
    # The counters survive a reload on purpose; they must not survive the
    # account being removed and re-added, which is a different account's worth
    # of history as far as anybody reading them is concerned.
    hass.data.get(DOMAIN, {}).pop(entry.entry_id, None)
    for key in (STORAGE_KEY_FORWARDER, STORAGE_KEY_IMPORT, STORAGE_KEY_RUNS):
        await _store(hass, key, entry).async_remove()
