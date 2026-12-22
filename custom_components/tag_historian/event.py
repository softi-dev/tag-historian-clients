"""An event entity for each load and each power machine Tag Historian counts runs of.

It fires ``run_finished`` when a run has finished, with when it started and
ended, how long it was and what it used. Should Tag Historian later find that
run otherwise it fires ``run_revised`` with what holds now, and should it turn
out to be none, ``run_withdrawn`` (runs.py says when each is said).

ONE ENTITY EACH, for as long as the load or the machine is there. A load
renamed in Tag Historian keeps its entity, its history and the automations
that point at it, and so does a machine whose power series is renamed or is
continued by a new plug's: its id is another then, and the answer says which it
had. One that is deleted there has its entity removed at the next
answer. They are on from the start: each is something the account's owner made
in Tag Historian, by name.

THE ENTITY ID is a load's name as it was when the entity was made, with
``_run`` after it (``event.water_heater_run``). A machine's is its power
entity's own id: ``event.washing_machine_power_run`` for
``sensor.washing_machine_power``. It is the same in every language:
automations point at it. The name is translated where it is shown, and follows
the name in Tag Historian.

THE STATE is Home Assistant's for an event entity: when the last event was
fired here, not when the run ended. The run's own times are the attributes
``start`` and ``end``.

A READ THAT FAILS LEAVES IT AS IT IS. The entity does not go unavailable when
Tag Historian cannot be reached: the last event stays what was last said. After
a reload or a restart it comes back from ``unavailable`` with the same state,
which the README's automation leaves out with ``not_from``
(tests/test_runs.py runs that automation as it is written there).

NO DEVICE, as for this integration's other entities: an appliance is not a
device Home Assistant has here, and a device each would be as many new cards.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from homeassistant.components.event import DOMAIN as EVENT_DOMAIN
from homeassistant.components.event import EventEntity
from homeassistant.const import STATE_UNAVAILABLE
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.storage import Store
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.util import slugify

from .const import DOMAIN, STORAGE_KEY_RUNS, STORAGE_VERSION
from .runs import EVENT_TYPES, MACHINE, FinishedRuns, RunEvent, Source, renamed

if TYPE_CHECKING:
    from . import TagHistorianConfigEntry

UNIQUE_ID_PART = "_run_"


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TagHistorianConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the event entities of one account's loads and machines, as they are named."""
    registry = er.async_get(hass)
    prefix = f"{entry.entry_id}{UNIQUE_ID_PART}"
    feed = FinishedRuns(
        hass,
        entry,
        entry.runtime_data.client,
        Store(hass, STORAGE_VERSION, STORAGE_KEY_RUNS.format(entry_id=entry.entry_id)),
    )
    known: dict[str, RunEventEntity] = {}

    def _entity(source: Source) -> RunEventEntity:
        entity = RunEventEntity(feed, f"{prefix}{source.source_id}", source)
        known[source.source_id] = entity
        return entity

    @callback
    def _carry_over(sources: dict[str, Source]) -> None:
        # The entity of a machine that has another id now is that machine's.
        # From the registry and not from what this run has seen, so that a
        # stop between the save and this is made good at the next start.
        registered = {
            existing.unique_id[len(prefix) :]: existing.entity_id
            for existing in er.async_entries_for_config_entry(registry, entry.entry_id)
            if existing.domain == EVENT_DOMAIN and existing.unique_id.startswith(prefix)
        }
        for old, new in renamed(registered, sources).items():
            registry.async_update_entity(registered[old], new_unique_id=f"{prefix}{new}")
            entity = known.pop(old, None)
            if entity is not None:
                known[new] = entity
                entity.async_become(f"{prefix}{new}", sources[new])

    @callback
    def _follow() -> None:
        if not feed.answered:
            return
        sources = feed.sources
        _carry_over(sources)
        # One that is no longer named is gone, and its entity has nothing to
        # fire again. First, so that the entity id is free for a successor.
        for existing in er.async_entries_for_config_entry(registry, entry.entry_id):
            if existing.domain != EVENT_DOMAIN or not existing.unique_id.startswith(prefix):
                continue
            source_id = existing.unique_id[len(prefix) :]
            if source_id not in sources:
                known.pop(source_id, None)
                registry.async_remove(existing.entity_id)
        new = [_entity(source) for key, source in sorted(sources.items()) if key not in known]
        if new:
            async_add_entities(new)
        if feed.has_events:
            entry.async_create_task(hass, feed.async_hand_out(), f"{DOMAIN} finished runs")

    # Those of an earlier run come back at once, with the last event each
    # fired, rather than when the API has answered.
    saved = await feed.async_load()
    _carry_over(saved)
    async_add_entities([_entity(source) for _, source in sorted(saved.items())])
    entry.async_on_unload(feed.async_add_listener(_follow))
    # In the background: setup, and with it the readings, waits for nothing here.
    entry.async_create_background_task(hass, feed.async_refresh(), f"{DOMAIN} finished runs")


def suggested_object_id(source: Source) -> str:
    """The entity id's own part: a machine's from its power entity, a load's from its name."""
    if source.kind == MACHINE:
        return slugify(source.tag.rpartition(".")[2]) or slugify(source.tag)
    return slugify(source.name) or slugify(source.source_id)


class RunEventEntity(CoordinatorEntity[FinishedRuns], EventEntity):
    """What Tag Historian says of the runs of one load or machine."""

    _attr_has_entity_name = True
    _attr_translation_key = "run"

    def __init__(self, feed: FinishedRuns, unique_id: str, source: Source) -> None:
        super().__init__(feed)
        self._source_id = source.source_id
        self._unsubscribe: CALLBACK_TYPE | None = None
        self._attr_unique_id = unique_id
        self._attr_event_types = list(EVENT_TYPES)
        self._attr_translation_placeholders = {"name": source.name}
        # Suggested, and the same in every language; the registry keeps what
        # it was given the first time.
        self.entity_id = f"{EVENT_DOMAIN}.{suggested_object_id(source)}_run"

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        # What was said before the entity was there comes now.
        self._unsubscribe = self.coordinator.async_subscribe(self._source_id, self._fire)
        self.async_on_remove(self._leave)

    @callback
    def _leave(self) -> None:
        if self._unsubscribe is not None:
            self._unsubscribe()
            self._unsubscribe = None

    @callback
    def async_become(self, unique_id: str, source: Source) -> None:
        """Go on as the entity of the same machine under the id it has now."""
        self._attr_unique_id = unique_id
        self._source_id = source.source_id
        if self._unsubscribe is not None:
            self._unsubscribe()
            self._unsubscribe = self.coordinator.async_subscribe(self._source_id, self._fire)

    @callback
    def _fire(self, event: RunEvent) -> None:
        state = self.hass.states.get(self.entity_id)
        if state is None or state.state == STATE_UNAVAILABLE:
            # Not yet written since it was added, as when the entry is
            # reloaded with an event waiting: it is there first, with the
            # event it had if it had one, so that this one is a change from
            # that, and an automation can tell it from the entity merely
            # coming back.
            self.async_write_ha_state()
        self._trigger_event(event.event_type, event.attributes())
        self.async_write_ha_state()

    @callback
    def _handle_coordinator_update(self) -> None:
        source = self.coordinator.sources.get(self._source_id)
        if source is not None and source.name != self._attr_translation_placeholders["name"]:
            self._attr_translation_placeholders = {"name": source.name}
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
        # what was fired. It is there for as long as Tag Historian names it.
        return self._source_id in self.coordinator.sources
