"""A device replaced in Home Assistant: offer to keep its years.

A new meter, plug or sensor comes with new entity ids, and a tag is named
after its entity's id (line_protocol.tag_name_for_entity). So a replaced
device splits its history in two - the old device's years under one tag, the
new one's readings under another, if the new entity is ever selected at all.
Tag Historian can keep the two as one history (``POST /api/tags/rename``, or
``/api/tags/merge`` when both are tags already), and this module is what
notices that there is something to offer.

WHAT IS NOTICED. An entity this entry sends ("the old one") that has been
gone for a while - removed from Home Assistant, or ``unavailable`` for
REPLACEMENT_UNAVAILABLE_HOURS - and exactly one other entity ("the new one")
that

* is the same kind of thing: the same domain, device class, unit, state class
  and entity category, the device class not empty;
* is in the same area, or on a device of the same name;
* reports now; and
* was created no more than REPLACEMENT_MAX_OVERLAP_HOURS before the old one
  went away. Two sensors that have reported side by side for longer than that
  are two sensors, not one and its successor.

One old entity with two possible successors, or one successor for two old
entities, is not offered at all: a card that guesses is worse than none, and
the Tags page in Tag Historian does the same by hand.

WHAT IS OFFERED. One repair card per pair, fixable. Nothing is done until the
card is answered:

* "Yes" asks Tag Historian to put the old tag's history under the new
  entity's name (renames.async_carry_history: a rename, or a merge when the
  new name is a tag already), and only when Tag Historian has done it is the
  selection changed - the new entity sent, the old one no longer. A request
  that fails changes nothing, and the card stays.
* "No" is remembered (the pair is never offered again) and changes nothing.
* Ignoring the card is Home Assistant's own dismissal, which it keeps. A
  dismissed card is never deleted from here, because deleting it would forget
  the dismissal and the next scan would raise it anew. Not by a scan, and not
  by opening it at a moment when its pair is not one (the new device's hub
  restarting): the dialog then says so and leaves the card as it was.

A card whose pair is no longer one - the old entity reports again - is
removed, unless it was dismissed. A dismissed card is removed only when its old
entity is no longer sent at all: that pair cannot be offered again, so there is
no dismissal left to keep.

THE CARD IS NOT WHAT IS ACTED ON. A card is up to one scan behind, and a
dismissed one may be months behind and can still be opened. So opening the
card, and "Yes" itself, look again (ReplacementWatch.async_is_pair): the old
entity must still be sent and gone, the new one still there and reporting, and
still its one successor. If not, nothing is asked of Tag Historian, nothing is
changed, the dialog says so, and the card is removed - unless it was dismissed
and its old entity is still sent, as above.

And "Yes" takes a round trip to Tag Historian. The new entity is found again
by its registry id when the answer is back: renamed in Home Assistant
meanwhile, it is the entity as it is called now that is sent, into the tag
that was just given the name the card asked for, and the rename handling
(renames.py) settles the rest as for any renamed entity.

A watch that has been stopped - its entry unloaded or removed - raises nothing
more, even if a scan of it was waiting for its save at that moment.

WHAT WAS MEASURED WHILE THE CARD WAITED. From the old entity going away to
"Yes" the new one measured and was not selected. That is in the recorder, and
the forwarder reads it back like any gap once the selection has changed
(StateForwarder.succeed): this module says from when - the old entity's going,
as the watch noted it or as the recorder last has it, and not before the new
entity was created. So "Yes" needs the entry to be running: it waits out a
reload, and for an entry that is not coming back by itself it changes nothing,
asks Tag Historian nothing, and says so.

WHAT IS NOT DONE. Nothing is changed in Home Assistant: its statistics stay
tied to the entity ids they were recorded under, and its Energy dashboard is
not repaired. And no reading is adjusted: for a meter, the card says to record
the replacement in Tag Historian ("Meter replaced at..."), which is what keeps
the jump between two meters from being counted as use.

A RENAME IS NOT A REPLACEMENT, and never reaches this module: renames.py
replaces a renamed entity's id in the selection in the registry event itself,
so the old id is not an entity this entry sends by the time anything here
looks. An entity removed and its id given to a new one is not one either: the
id is alive, and there is nothing to join.

What an entity was - its device class, unit, area - cannot be asked once it
has been removed, so it is kept for each entity sent while it is there
(``profiles`` in .storage, beside when each was first found gone). An entity
removed before this module ever saw it is therefore not offered.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final

from homeassistant.components.repairs import RepairsFlow
from homeassistant.config_entries import ConfigEntry, ConfigEntryState
from homeassistant.const import STATE_UNAVAILABLE, STATE_UNKNOWN
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.data_entry_flow import FlowResult
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.event import async_call_later, async_track_time_interval
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .api import LineageOutcome
from .const import (
    CONF_ENTITIES,
    CONF_SEND_AS,
    DOMAIN,
    ISSUE_ENTITY_REPLACED,
    LOGGER,
    REPLACE_DEVICE_URL,
    REPLACEMENT_ENTRY_WAIT_SECONDS,
    REPLACEMENT_FIRST_SCAN_SECONDS,
    REPLACEMENT_MAX_OVERLAP_HOURS,
    REPLACEMENT_SCAN_MINUTES,
    REPLACEMENT_UNAVAILABLE_HOURS,
    STORAGE_KEY_REPLACEMENTS,
    STORAGE_VERSION,
)
from .history import async_last_recorded
from .line_protocol import tag_name_for_entity
from .renames import async_carry_history, send_as
from .words import Words, words

if TYPE_CHECKING:
    from collections.abc import Mapping

# hass.data key: {entry_id: ReplacementWatch}. NOT hass.data[DOMAIN], which
# holds one ForwarderStats per entry id and nothing else (async_get_stats).
_WATCHES: Final = f"{DOMAIN}_replacement_watches"

# A meter, to Home Assistant: a sensor whose value is a running total.
_METER_STATE_CLASSES: Final = frozenset({"total", "total_increasing"})


@dataclass(frozen=True)
class Profile:
    """What kind of thing an entity is, and where - all that a successor is matched on."""

    registry_id: str | None
    domain: str
    device_class: str | None
    unit: str | None
    state_class: str | None
    entity_category: str | None
    area_id: str | None
    device_name: str | None
    # What the entity is called on its device ("Power", "Energy L1"): only
    # ever a tie-break between two successors that fit equally.
    label: str | None

    @property
    def is_meter(self) -> bool:
        return self.state_class in _METER_STATE_CLASSES

    @classmethod
    def from_saved(cls, saved: Mapping[str, Any]) -> Profile:
        """A profile as it was written to .storage, whatever version wrote it."""
        return cls(
            **{
                field: _text(saved.get(field))
                for field in cls.__dataclass_fields__
                if field != "domain"
            },
            domain=str(saved.get("domain") or ""),
        )


def _text(value: object) -> str | None:
    """A registry or attribute value as the text it is compared by, or None for none."""
    if value is None:
        return None
    text = str(getattr(value, "value", value)).strip()
    return text or None


def _profile(hass: HomeAssistant, entity_id: str, entry: er.RegistryEntry | None) -> Profile:
    """The profile of an entity as it is now, from the registries and its state."""
    state = hass.states.get(entity_id)
    attributes: Mapping[str, Any] = state.attributes if state is not None else {}
    device = (
        dr.async_get(hass).async_get(entry.device_id)
        if entry is not None and entry.device_id
        else None
    )
    capabilities: Mapping[str, Any] = (entry.capabilities if entry is not None else None) or {}
    return Profile(
        registry_id=entry.id if entry is not None else None,
        domain=entity_id.split(".", 1)[0],
        device_class=_text(
            (entry.device_class or entry.original_device_class) if entry is not None else None
        )
        or _text(attributes.get("device_class")),
        unit=_text(entry.unit_of_measurement if entry is not None else None)
        or _text(attributes.get("unit_of_measurement")),
        state_class=_text(capabilities.get("state_class")) or _text(attributes.get("state_class")),
        entity_category=_text(entry.entity_category) if entry is not None else None,
        area_id=_text(entry.area_id if entry is not None else None)
        or _text(device.area_id if device is not None else None),
        device_name=_text((device.name_by_user or device.name) if device is not None else None),
        label=_text(
            (entry.translation_key or entry.original_name) if entry is not None else None
        ),
    )


def _same_kind(old: Profile, new: Profile) -> bool:
    return (
        old.device_class is not None
        and old.domain == new.domain
        and old.device_class == new.device_class
        and old.unit == new.unit
        and old.state_class == new.state_class
        and old.entity_category == new.entity_category
    )


def _same_device_name(old: Profile, new: Profile) -> bool:
    return (
        old.device_name is not None
        and new.device_name is not None
        and old.device_name.casefold() == new.device_name.casefold()
    )


def _same_place(old: Profile, new: Profile) -> bool:
    return (old.area_id is not None and old.area_id == new.area_id) or _same_device_name(old, new)


def _reports(hass: HomeAssistant, entity_id: str) -> bool:
    state = hass.states.get(entity_id)
    return state is not None and state.state not in (STATE_UNAVAILABLE, STATE_UNKNOWN)


def replaced_issue_id(entry: ConfigEntry, old: str, new: str) -> str:
    """One card per pair, per account."""
    return f"{ISSUE_ENTITY_REPLACED}_{entry.entry_id}_{old}_{new}"


def _issue_prefix(entry: ConfigEntry) -> str:
    return f"{ISSUE_ENTITY_REPLACED}_{entry.entry_id}_"


def replaced_placeholders(
    words: Words, old: str, new: str, *, meter: bool, sent_already: bool = False
) -> dict[str, str]:
    """What the card and its fix flow print.

    The line about a meter is common.replaced_meter_note in translations/
    (words.py): whether it applies is only known here. So is which of two
    things is true of what the new entity measured before the answer
    (common.replaced_stretch_*): read back from the recorder, for one that is
    not sent yet; not added, for one that is selected already
    (StateForwarder.succeed).
    """
    return {
        "old": old,
        "new": new,
        "old_tag": tag_name_for_entity(old),
        "new_tag": tag_name_for_entity(new),
        "stretch_note": (
            words.say("replaced_stretch_not_read", old=old, new=new)
            if sent_already
            else words.say("replaced_stretch_read", old=old, new=new)
        ),
        "meter_note": "\n\n" + words.say("replaced_meter_note", new=new) if meter else "",
    }


@callback
def async_raise_replaced_issue(
    hass: HomeAssistant, entry: ConfigEntry, old: str, new: str, *, meter: bool
) -> None:
    """The card that offers to keep the old entity's years - fixable, and kept across restarts.

    Raised again at every scan for as long as the pair is one, which costs
    nothing: the registry keeps one issue per id, and keeps its dismissal.
    """
    ir.async_create_issue(
        hass,
        DOMAIN,
        replaced_issue_id(entry, old, new),
        is_fixable=True,
        is_persistent=True,
        severity=ir.IssueSeverity.WARNING,
        translation_key=ISSUE_ENTITY_REPLACED,
        translation_placeholders=replaced_placeholders(words(hass), old, new, meter=meter),
        learn_more_url=REPLACE_DEVICE_URL,
        data={
            "entry_id": entry.entry_id,
            "old": old,
            "new": new,
            "meter": "yes" if meter else "no",
        },
    )


def _empty() -> dict[str, Any]:
    return {"profiles": {}, "gone_since": {}, "declined": []}


def _store(hass: HomeAssistant, entry: ConfigEntry) -> Store[dict[str, Any]]:
    return Store(hass, STORAGE_VERSION, STORAGE_KEY_REPLACEMENTS.format(entry_id=entry.entry_id))


async def _async_load(hass: HomeAssistant, entry: ConfigEntry) -> dict[str, Any]:
    saved = await _store(hass, entry).async_load()
    data = _empty()
    if isinstance(saved, dict):
        for key, kind in (("profiles", dict), ("gone_since", dict), ("declined", list)):
            if isinstance(saved.get(key), kind):
                data[key] = saved[key]
    return data


class ReplacementWatch:
    """Looks, now and then, for a sent entity that is gone and its one successor."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry, data: dict[str, Any]) -> None:
        self.hass = hass
        self._entry = entry
        self._data = data
        self._store = _store(hass, entry)
        self._stopped = False

    @callback
    def async_start(self) -> CALLBACK_TYPE:
        """Scan a while after the entry is set up, and at an interval from then on."""

        async def _scan(_now: datetime) -> None:
            await self.async_scan()

        stop = [
            async_call_later(self.hass, REPLACEMENT_FIRST_SCAN_SECONDS, _scan),
            async_track_time_interval(
                self.hass, _scan, timedelta(minutes=REPLACEMENT_SCAN_MINUTES)
            ),
        ]

        @callback
        def _stop() -> None:
            for cancel in stop:
                cancel()
            self._stopped = True
            self.hass.data.get(_WATCHES, {}).pop(self._entry.entry_id, None)

        return _stop

    def _declined(self, old: str, new: str) -> bool:
        return [old, new] in self._data["declined"]

    async def async_decline(self, old: str, new: str) -> None:
        """ "No, two devices": never offered again."""
        if not self._declined(old, new):
            self._data["declined"].append([old, new])
            await self._store.async_save(self._data)

    def gone_since(self, old: str) -> datetime | None:
        """When the old entity was first found gone, for as long as that is kept."""
        return dt_util.parse_datetime(str(self._data["gone_since"].get(old) or ""))

    async def async_forget(self, old: str) -> None:
        """The old entity is no longer sent: nothing is kept of it."""
        self._data["profiles"].pop(old, None)
        self._data["gone_since"].pop(old, None)
        await self._store.async_save(self._data)

    async def async_is_pair(self, old: str, new: str) -> bool:
        """Whether ``old`` is gone and ``new`` its one successor right now, not when a card said so."""
        before = repr(self._data)
        pairs = self._pairs(dt_util.utcnow())
        if repr(self._data) != before:
            await self._store.async_save(self._data)
        return any((gone, successor) == (old, new) for gone, successor, _meter in pairs)

    async def async_scan(self) -> list[tuple[str, str]]:
        """Note who is gone, raise a card for every pair, remove the cards that are stale.

        Returns the pairs it found, declined ones left out.
        """
        if not self.hass.is_running:
            # Starting up: every entity of an integration not loaded yet looks
            # gone. The interval comes round again.
            return []
        before = repr(self._data)
        pairs = self._pairs(dt_util.utcnow())
        if repr(self._data) != before:
            await self._store.async_save(self._data)
            # A scan is a task of Home Assistant's, not of the entry: an
            # unload or a removal while it waited here does not cancel it.
            if self.hass.config_entries.async_get_entry(self._entry.entry_id) is None:
                # Removed, and what was kept with it (async_forget_replacements):
                # what was just written is nobody's.
                await self._store.async_remove()
                return []
            if self._stopped:
                return []  # the watch the reload started speaks from here on

        current = set()
        for old, new, meter in pairs:
            current.add(replaced_issue_id(self._entry, old, new))
            async_raise_replaced_issue(self.hass, self._entry, old, new, meter=meter)

        registry = ir.async_get(self.hass)
        prefix = _issue_prefix(self._entry)
        selected = self._entry.options.get(CONF_ENTITIES, [])
        for (domain, issue_id), issue in list(registry.issues.items()):
            if (
                domain == DOMAIN
                and issue_id.startswith(prefix)
                and issue_id not in current
                # A dismissed card stays, or the dismissal goes with it -
                # unless its old entity is no longer sent, when there is
                # nothing left that could be asked again.
                and (
                    issue.dismissed_version is None
                    or (issue.data or {}).get("old") not in selected
                )
            ):
                ir.async_delete_issue(self.hass, DOMAIN, issue_id)
        return [(old, new) for old, new, _meter in pairs]

    def _note_who_is_gone(self, now: datetime) -> dict[str, tuple[Profile, datetime]]:
        """Bring profiles and gone_since up to date; the entities gone for long enough."""
        registry = er.async_get(self.hass)
        selected = list(self._entry.options.get(CONF_ENTITIES, []))
        profiles: dict[str, Any] = self._data["profiles"]
        gone_since: dict[str, str] = self._data["gone_since"]

        for kept in (profiles, gone_since):
            for entity_id in [entity_id for entity_id in kept if entity_id not in selected]:
                del kept[entity_id]

        gone: dict[str, tuple[Profile, datetime]] = {}
        for entity_id in selected:
            entry = registry.async_get(entity_id)
            state = self.hass.states.get(entity_id)
            saved = profiles.get(entity_id)
            if entry is not None and saved is not None and saved.get("registry_id") != entry.id:
                # Another entity has this id now (removed, and its id given to
                # a new one): what was kept is not about it.
                saved = None
                gone_since.pop(entity_id, None)

            if state is not None and state.state != STATE_UNAVAILABLE:
                profiles[entity_id] = asdict(_profile(self.hass, entity_id, entry))
                gone_since.pop(entity_id, None)
                continue

            if saved is None and entry is not None:
                # Unavailable since before anything was kept of it: the
                # registry still says what it is.
                saved = profiles[entity_id] = asdict(_profile(self.hass, entity_id, entry))
            if entity_id not in gone_since:
                # An unavailable state says since when - within this run of
                # Home Assistant, which is why it is written down.
                since = min(now, state.last_changed) if state is not None else now
                gone_since[entity_id] = since.isoformat()
            if saved is None:
                continue  # never seen, and not in the registry: nothing to match on

            since = dt_util.parse_datetime(gone_since[entity_id]) or now
            removed = entry is None and saved.get("registry_id") is not None
            if removed or now - since >= timedelta(hours=REPLACEMENT_UNAVAILABLE_HOURS):
                gone[entity_id] = (Profile.from_saved(saved), since)
        return gone

    def _pairs(self, now: datetime) -> list[tuple[str, str, bool]]:
        """(old, new, whether it is a meter) for every old entity with exactly one successor."""
        gone = self._note_who_is_gone(now)
        # An entity renamed in Home Assistant whose tag has not been renamed
        # yet is in the middle of another decision (renames.py); it is
        # neither an old entity nor a successor until that one is made.
        undecided = send_as(self._entry.options)
        gone = {old: found for old, found in gone.items() if old not in undecided}
        if not gone:
            return []

        registry = er.async_get(self.hass)
        candidates: dict[str, tuple[er.RegistryEntry, Profile]] = {}
        for entry in registry.entities.values():
            if (
                entry.entity_id in gone
                or entry.entity_id in undecided
                or entry.disabled
                or entry.platform == DOMAIN
                or not _reports(self.hass, entry.entity_id)
            ):
                continue
            candidates[entry.entity_id] = (entry, _profile(self.hass, entry.entity_id, entry))

        overlap = timedelta(hours=REPLACEMENT_MAX_OVERLAP_HOURS)
        successors: dict[str, list[str]] = {}
        for old, (profile, since) in gone.items():
            fits = [
                (new, candidate)
                for new, (entry, candidate) in candidates.items()
                if entry.id != profile.registry_id
                and _same_kind(profile, candidate)
                and _same_place(profile, candidate)
                # Side by side for longer than this: two sensors, not one and
                # its successor. An entity from before Home Assistant kept
                # this date has the oldest there is, and is never one.
                and since - entry.created_at <= overlap
            ]
            # The closest fit only: a device of the same name before a
            # neighbour in the same area, and then the same entity of it.
            for closer in (
                lambda candidate, profile=profile: _same_device_name(profile, candidate),
                lambda candidate, profile=profile: profile.label is not None
                and candidate.label == profile.label,
            ):
                if len(fits) > 1 and (narrowed := [fit for fit in fits if closer(fit[1])]):
                    fits = narrowed
            successors[old] = [new for new, _candidate in fits]

        claimed: dict[str, int] = {}
        for news in successors.values():
            if len(news) == 1:
                claimed[news[0]] = claimed.get(news[0], 0) + 1

        pairs: list[tuple[str, str, bool]] = []
        for old, news in successors.items():
            if len(news) != 1 or claimed[news[0]] != 1:
                if news:
                    LOGGER.debug(
                        "Tag Historian: %s is gone and %s could each be its successor, "
                        "or be another entity's; not offered",
                        old,
                        ", ".join(news),
                    )
                continue
            if not self._declined(old, news[0]):
                pairs.append((old, news[0], gone[old][0].is_meter))
        return pairs


async def async_start_replacement_watch(hass: HomeAssistant, entry: ConfigEntry) -> CALLBACK_TYPE:
    """At setup: start looking for replaced devices. Returns what stops it."""
    watch = ReplacementWatch(hass, entry, await _async_load(hass, entry))
    hass.data.setdefault(_WATCHES, {})[entry.entry_id] = watch
    return watch.async_start()


async def _async_watch(hass: HomeAssistant, entry: ConfigEntry) -> ReplacementWatch:
    """The entry's watch while it is loaded; one over what is saved otherwise."""
    watch = hass.data.get(_WATCHES, {}).get(entry.entry_id)
    if watch is None:
        watch = ReplacementWatch(hass, entry, await _async_load(hass, entry))
    return watch


async def async_forget_replacements(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Every replacement card of this entry, and what was kept - for an entry being removed."""
    prefix = _issue_prefix(entry)
    for domain, issue_id in list(ir.async_get(hass).issues):
        if domain == DOMAIN and issue_id.startswith(prefix):
            ir.async_delete_issue(hass, DOMAIN, issue_id)
    hass.data.get(_WATCHES, {}).pop(entry.entry_id, None)
    await _store(hass, entry).async_remove()


class EntityReplacedRepairFlow(RepairsFlow):
    """A device was replaced: keep the old entity's years under the new one, or say it was not.

    Two choices, and the card says what each does. Nothing is changed before
    one is chosen, and nothing is changed by "Yes" unless Tag Historian has
    done its part first: the selection follows the tag, never the other way
    round, so a request that fails leaves everything as it was.
    """

    def __init__(self, entry: ConfigEntry, old: str, new: str, meter: bool) -> None:
        self._entry = entry
        self._old = old
        self._new = new
        self._meter = meter

    async def _async_no_longer_applies(self) -> FlowResult | None:
        """None while the pair is still one; otherwise the card removed and the dialog saying so.

        The card says what was true when it was raised. The old entity may
        have come back since (a scan is a quarter of an hour apart, and a
        dismissed card is kept for as long as it is dismissed), or the new
        one may be gone: to carry the history then would rename a living tag
        and stop sending a working entity.
        """
        entry = self.hass.config_entries.async_get_entry(self._entry.entry_id)
        if entry is not None and await (
            await _async_watch(self.hass, self._entry)
        ).async_is_pair(self._old, self._new):
            return None
        issue_id = replaced_issue_id(self._entry, self._old, self._new)
        issue = ir.async_get(self.hass).async_get_issue(DOMAIN, issue_id)
        if (
            issue is not None
            and issue.dismissed_version is not None
            and entry is not None
            and self._old in entry.options.get(CONF_ENTITIES, [])
        ):
            # The rule the scan goes by: a dismissed card is kept while its
            # old entity is sent. Deleted here, the dismissal went with it,
            # and the next scan that found the pair again raised the card
            # anew - opened in a bad moment, an ignored card came back.
            return self.async_abort(
                reason="not_now_still_ignored",
                description_placeholders={"old": self._old, "new": self._new},
            )
        ir.async_delete_issue(self.hass, DOMAIN, issue_id)
        return self.async_abort(
            reason="no_longer_applies",
            description_placeholders={"old": self._old, "new": self._new},
        )

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        return await self.async_step_replaced_choice()

    async def async_step_replaced_choice(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        """The menu. Home Assistant's flow manager shows no step that has no method of its name."""
        if (stale := await self._async_no_longer_applies()) is not None:
            return stale
        return self.async_show_menu(
            step_id="replaced_choice",
            menu_options=["keep_years", "not_replaced"],
            description_placeholders=replaced_placeholders(
                words(self.hass),
                self._old,
                self._new,
                meter=self._meter,
                sent_already=self._new in self._entry.options.get(CONF_ENTITIES, []),
            ),
        )

    async def _async_running(self) -> bool:
        """Whether the entry is running, waiting out a reload that is under way.

        The answer needs the entry's forwarder: it holds what is left of the
        old entity, and is what reads back what the new one measured
        meanwhile (StateForwarder.succeed). An option changed or an entity
        renamed a moment ago reloads the entry, which takes seconds, and is
        waited for. An entry that is disabled, could not be set up or waits
        for a new key is not: nobody knows for how long.
        """
        entry = self._entry
        waiting = (
            ConfigEntryState.NOT_LOADED,
            ConfigEntryState.SETUP_IN_PROGRESS,
            ConfigEntryState.UNLOAD_IN_PROGRESS,
        )
        until = dt_util.utcnow() + timedelta(seconds=REPLACEMENT_ENTRY_WAIT_SECONDS)
        while (
            entry.state in waiting
            and entry.disabled_by is None
            and dt_util.utcnow() < until
            and self.hass.config_entries.async_get_entry(entry.entry_id) is not None
        ):
            # By Home Assistant's clock, like every other wait here.
            looked = asyncio.Event()

            @callback
            def _look_again(_now: datetime, looked: asyncio.Event = looked) -> None:
                looked.set()

            async_call_later(self.hass, 0.25, _look_again)
            await looked.wait()
        return entry.state is ConfigEntryState.LOADED

    async def _async_stretch_since(
        self, went: datetime | None, fitted: er.RegistryEntry | None
    ) -> float | None:
        """The earliest the stretch can begin in which the new entity measured and was not sent.

        When the new entity was created. The forwarder raises that to the
        newest reading it knows of the old one (:meth:`StateForwarder.succeed`),
        and the one the reload builds to Tag Historian's newest reading of the
        tag: the one history goes on from the old entity's LAST READING.

        Not from the moment the old entity was found gone, which this used to
        be. A new device is often fitted before the old one is marked
        unavailable or deleted - a battery sensor that died is "unavailable"
        only when its timeout has passed, hours later; a dead device is deleted
        when somebody gets to it - and a successor may have been there for up
        to REPLACEMENT_MAX_OVERLAP_HOURS. What it measured from the old one's
        last reading to that moment was neither sent nor counted, with the
        recorder holding all of it.

        Only where the registry no longer says when the new entity was made is
        it when the old one went away: when it was first found gone, or - a
        look is up to a quarter of an hour late, and later still after a
        restart - the last thing the recorder has of an id nothing has any
        more, where that is earlier.
        """
        if fitted is not None:
            # From just before it: a gap is read from after where it begins.
            return (fitted.created_at - timedelta(microseconds=1)).timestamp()
        if went is None:
            return None
        gone = (
            er.async_get(self.hass).async_get(self._old) is None
            and self.hass.states.get(self._old) is None
        )
        try:
            # Only of an id nothing has now: otherwise the last thing recorded
            # under it is another entity's, or the old one's own "unavailable".
            if gone and (last := await async_last_recorded(self.hass, self._old)) is not None:
                went = min(went, last)
        except Exception:  # the recorder failing takes the earlier moment away, no more
            LOGGER.debug("Tag Historian could not read when %s was last recorded", self._old)
        return went.timestamp()

    async def async_step_keep_years(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        # Again, and not only when the dialog opened: it may have stood open.
        # This also covers an old entity deselected, or a card answered from
        # another window, since.
        if (stale := await self._async_no_longer_applies()) is not None:
            return stale
        # Before Tag Historian is asked anything: an entry that is not running
        # cannot take the old entity's held readings to the new tag or read
        # the new one's back, and the answer would be half done.
        if not await self._async_running():
            return self.async_abort(reason="not_loaded")

        # The tag the old entity's readings went to: its own, or - for one
        # renamed in Home Assistant whose tag has not been yet - the tag it is
        # still sent under (renames.py).
        history = send_as(self._entry.options).get(self._old, self._old)
        # The new entity, by what a rename does not change: the request below
        # takes a round trip, and it may be called something else after it.
        registry = er.async_get(self.hass)
        fitted = registry.async_get(self._new)
        result = await async_carry_history(
            self.hass, self._entry, self._new, history, merge=False
        )
        if result.outcome is LineageOutcome.UNAVAILABLE:
            return self.async_abort(reason="carry_unavailable")
        if result.outcome not in (LineageOutcome.DONE, LineageOutcome.NOT_FOUND):
            return self.async_abort(
                reason="carry_refused",
                description_placeholders={
                    "message": result.message or words(self.hass).say("no_reason_given")
                },
            )
        # NOT_FOUND: nothing was ever stored under the old name. There are no
        # years to keep, and the new entity is simply sent from here on.

        if self.hass.config_entries.async_get_entry(self._entry.entry_id) is None:
            return self.async_create_entry(data={})  # removed while the request was out
        # Stopped while the request was out, and not back: Tag Historian has
        # done its part, and nothing is changed here - the card stays, and
        # answered again it asks for what is done already, which Tag Historian
        # answers as done. Changing the selection without the forwarder would
        # leave what the last run saved of the old entity to go out under the
        # old name at the next start: a stray tag, where Tag Historian had
        # nothing under that name to make a former name of.
        watch = await _async_watch(self.hass, self._entry)
        for _ in range(3):
            if not await self._async_running():
                return self.async_abort(reason="stopped_meanwhile")
            forwarder = self._entry.runtime_data.forwarder
            since = await self._async_stretch_since(watch.gone_since(self._old), fitted)
            # What the recorder holds of the old entity's gap and no pass has
            # read back: after this nobody reads it, and it is counted.
            unread_until = await forwarder.async_unread_of(self._old)
            if (
                self._entry.state is ConfigEntryState.LOADED
                and self._entry.runtime_data.forwarder is forwarder
            ):
                break  # still the forwarder that was asked
        else:
            return self.async_abort(reason="stopped_meanwhile")
        # NOTHING IS AWAITED FROM HERE to the change of the selection: what is
        # read below is acted on as it is read.
        LOGGER.info(
            "Tag Historian: %s replaced %s; its history continues as %s",
            self._new,
            self._old,
            tag_name_for_entity(self._new),
        )
        # Read fresh, after the request: the options may have changed while
        # it was out. The new entity takes the old one's place in the
        # selection, once; the old one sends nothing more, under any name.
        options = self._entry.options
        # And the registry too. Renamed in Home Assistant while the request
        # was out, the new entity was not selected yet, so the rename handling
        # passed it by (renames.async_follow_rename): selected under the id
        # the card was raised with, the entry would send an entity that does
        # not exist, and say nothing. It is selected as it is called now, and
        # sent into the tag that has just been given the name asked for -
        # which the rename handling settles like any other rename.
        current = registry.async_get(fitted.id) if fitted is not None else None
        sent = current.entity_id if current is not None else self._new
        # A reading of the old entity the forwarder still holds - writes held
        # up since before it went away - goes where the new one is sent, not
        # under a name that may be no tag's any more. And what the new one
        # measured since the old one went is the new forwarder's to read back.
        # Before the selection changes: that reloads the entry, and its last
        # flush sends what is held.
        forwarder.succeed(
            self._old, self._new, sent=sent, since=since, unread_until=unread_until
        )
        selected = list(
            dict.fromkeys(
                sent if entity_id in (self._old, self._new) else entity_id
                for entity_id in options.get(CONF_ENTITIES, [])
            )
        )
        if sent not in selected:
            selected.append(sent)
        mapping = {
            entity_id: was
            for entity_id, was in send_as(options).items()
            if self._old not in (entity_id, was) and entity_id not in (self._new, sent)
        }
        if sent != self._new:
            mapping[sent] = self._new
        self.hass.config_entries.async_update_entry(
            self._entry, options={**options, CONF_ENTITIES: selected, CONF_SEND_AS: mapping}
        )
        # Last: until the selection had changed, a "not now" above had to
        # leave the card as it was, with what it is raised from.
        await watch.async_forget(self._old)
        return self.async_create_entry(data={})

    async def async_step_not_replaced(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        await (await _async_watch(self.hass, self._entry)).async_decline(self._old, self._new)
        return self.async_create_entry(data={})
