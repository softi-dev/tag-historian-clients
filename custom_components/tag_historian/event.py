"""An event entity for each load Tag Historian recognises on the account.

It fires ``run_finished`` when Tag Historian has found that the load finished
a run, with when the run started and ended, how long it was and what it used.
Should Tag Historian later store that run otherwise it fires ``run_revised``
with what holds now, and should the run turn out to be none, ``run_withdrawn``
(runs.py says when each is said).

ONE ENTITY A LOAD, for as long as the load is there. Its unique id is the
load's id in Tag Historian, so a load renamed there keeps its entity, its
history and the automations that point at it. A load deleted in Tag Historian
has its entity removed the next time the feed answers without it.

THE ENTITY ID is the load's name as it was when the entity was made, with
``_run`` after it (``event.water_heater_run``), in every language: automations
point at it. The name is translated where it is shown, and follows the load's
name in Tag Historian.

THE STATE is Home Assistant's for an event entity: when the last event was
fired here, not when the run ended. The run's own times are the attributes
``start`` and ``end``.

A READ THAT FAILS LEAVES IT AS IT IS. The entity does not go unavailable when
Tag Historian cannot be reached: the last event stays what was last said.
Home Assistant itself still shows it as a change of state when the entity
comes back after a reload or a restart, and when its name changes, with the
last event's attributes; the README's automation tells those from a new event
(tests/test_runs.py runs that automation as it is written there).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from homeassistant.components.event import DOMAIN as EVENT_DOMAIN
from homeassistant.components.event import EventEntity
from homeassistant.const import STATE_UNAVAILABLE
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.storage import Store
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.util import slugify

from .const import DOMAIN, STORAGE_KEY_RUNS, STORAGE_VERSION
from .runs import EVENT_TYPES, Load, RunEvent, RunFeed

if TYPE_CHECKING:
    from . import TagHistorianConfigEntry

UNIQUE_ID_PART = "_load_run_"


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TagHistorianConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the event entities of one account's loads, as the feed names them."""
    registry = er.async_get(hass)
    prefix = f"{entry.entry_id}{UNIQUE_ID_PART}"
    feed = RunFeed(
        hass,
        entry,
        entry.runtime_data.client,
        Store(hass, STORAGE_VERSION, STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)),
    )
    known: set[str] = set()

    def _entity(load: Load) -> LoadRunEvent:
        known.add(load.load_id)
        return LoadRunEvent(feed, f"{prefix}{load.load_id}", load)

    @callback
    def _follow() -> None:
        if not feed.answered:
            return
        loads = feed.loads
        new = [_entity(load) for load_id, load in sorted(loads.items()) if load_id not in known]
        if new:
            async_add_entities(new)
        # A load that Tag Historian no longer names is gone, and its entity
        # has nothing to fire again.
        for existing in er.async_entries_for_config_entry(registry, entry.entry_id):
            if existing.domain != EVENT_DOMAIN or not existing.unique_id.startswith(prefix):
                continue
            load_id = existing.unique_id[len(prefix) :]
            if load_id not in loads:
                known.discard(load_id)
                registry.async_remove(existing.entity_id)

    # The loads of an earlier run come back at once, with the last event each
    # fired, rather than when the feed has answered.
    saved = await feed.async_load()
    async_add_entities([_entity(load) for _, load in sorted(saved.items())])
    # In this order: the entities of new loads are made, then the answer's
    # events are fired - on those that are there, the rest wait for theirs.
    entry.async_on_unload(feed.async_add_listener(_follow))
    entry.async_on_unload(feed.async_add_listener(feed.async_hand_out))
    # In the background: setup, and with it the readings, waits for nothing here.
    entry.async_create_background_task(hass, feed.async_refresh(), f"{DOMAIN} load runs")


class LoadRunEvent(CoordinatorEntity[RunFeed], EventEntity):
    """What Tag Historian says of one load's runs, as they are said."""

    _attr_has_entity_name = True
    _attr_translation_key = "load_run"

    def __init__(self, feed: RunFeed, unique_id: str, load: Load) -> None:
        super().__init__(feed)
        self._load_id = load.load_id
        self._attr_unique_id = unique_id
        self._attr_event_types = list(EVENT_TYPES.values())
        self._attr_translation_placeholders = {"name": load.name}
        # Suggested, and the same in every language; the registry keeps what
        # it was given the first time.
        self.entity_id = f"{EVENT_DOMAIN}.{slugify(load.name) or slugify(load.load_id)}_run"

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        # What the feed said of this load before the entity was there comes now.
        self.async_on_remove(self.coordinator.async_subscribe(self._load_id, self._fire))

    @callback
    def _fire(self, event: RunEvent) -> None:
        state = self.hass.states.get(self.entity_id)
        if state is None or state.state == STATE_UNAVAILABLE:
            # Not yet written since it was added - a load first named with
            # its run, or the entry reloaded with an event waiting: it is
            # there first, with the event it had if it had one, so that this
            # one is a change from that, and an automation can tell it from
            # the entity merely coming back.
            self.async_write_ha_state()
        self._trigger_event(event.event_type, event.attributes())
        self.async_write_ha_state()

    @callback
    def _handle_coordinator_update(self) -> None:
        load = self.coordinator.loads.get(self._load_id)
        if load is not None and load.name != self._attr_translation_placeholders["name"]:
            self._attr_translation_placeholders = {"name": load.name}
            # Home Assistant keeps the name it worked out the first time, and
            # drops it only when _attr_name is set, which a translated name
            # never is. Dropping it here has the new placeholder read; where a
            # Home Assistant keeps it elsewhere this does nothing, and the
            # name is right again from the next reload (binary_sensor.py).
            self.__dict__.pop("name", None)
        super()._handle_coordinator_update()

    @property
    def available(self) -> bool:
        # Not the coordinator's: a read that failed takes nothing back of
        # what was fired, and an entity that went unavailable for it would
        # come back with its last event as a change of state, which a state
        # trigger takes for the run finishing again. It is there for as long
        # as Tag Historian names the load.
        return self._load_id in self.coordinator.loads
