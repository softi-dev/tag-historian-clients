"""An "Unusual" binary sensor for each entity whose tag has a proven normal range.

On while the tag's latest finished hour lay outside the limits Tag Historian
judges it by; off while it lay inside. Its attributes are that hour, its
value, the limits, and what chose them - the hour of the day, the kind of day,
the time of year or the weather, whichever Tag Historian really used.

ONLY WHERE THERE IS SOMETHING TO SAY. An entity gets one the first time Tag
Historian answers for its tag, which takes a range learned from twelve months
or more of the tag's own history that has held on that history. After that,
whenever the answer does not have the tag - the hour could not be judged, the
alert was turned off in Tag Historian, the API did not answer - the sensor is
unavailable. It is never left at its last state, and never guessed.

DISABLED UNTIL SOMEBODY WANTS IT. Every series with a year of history can get
one, which on a large install is over a hundred at once: they are listed among
the integration's entities, by name, and Home Assistant creates, records and
shows only those that are enabled there.

THE ENTITY ID is the source's with ``_unusual`` after it
(``binary_sensor.house_power_unusual``), in every language: automations point
at it. The name is translated where it is shown.

THE NAME is the source's, as Home Assistant shows it now: from its state, or
from the registry while it has no state yet - this entry is often set up
before the source's own integration after a restart - and it follows the
source when that gets its state or a new name. The entity id is the name only
when Home Assistant knows nothing else of the source.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from homeassistant.components.binary_sensor import (
    DOMAIN as BINARY_SENSOR_DOMAIN,
)
from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)
from homeassistant.core import Event, HomeAssistant, callback, split_entity_id
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.event import async_track_state_change_event
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import CONF_ENTITIES, DOMAIN
from .renames import send_as
from .unusual import UnusualCoordinator, UnusualHour, tag_key

if TYPE_CHECKING:
    from . import TagHistorianConfigEntry

UNIQUE_ID_PART = "_unusual_"


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TagHistorianConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the Unusual sensors of one account, as their tags are answered for."""
    options = entry.options
    selected = list(options.get(CONF_ENTITIES, []))
    renamed = send_as(options)
    registry = er.async_get(hass)
    prefix = f"{entry.entry_id}{UNIQUE_ID_PART}"

    # What each selected entity is known by here: its registry id, which a
    # rename in Home Assistant does not change, or its entity id when it has
    # none. And the tag its readings are sent under (renames.py).
    sources: dict[str, str] = {}
    for entity_id in selected:
        registered = registry.async_get(entity_id)
        sources[registered.id if registered else entity_id] = entity_id

    # A sensor made for an entity that is no longer sent has nothing to say
    # again: it goes with the selection.
    made_before: set[str] = set()
    for existing in er.async_entries_for_config_entry(registry, entry.entry_id):
        if existing.domain != BINARY_SENSOR_DOMAIN or not existing.unique_id.startswith(prefix):
            continue
        source = existing.unique_id[len(prefix) :]
        if source in sources:
            made_before.add(source)
        else:
            registry.async_remove(existing.entity_id)

    if not selected:
        return

    coordinator = UnusualCoordinator(
        hass, entry, entry.runtime_data.client, lambda: any_shown(registry, entry.entry_id)
    )
    known: set[str] = set()

    def _sensor(source: str) -> UnusualSensor:
        entity_id = sources[source]
        known.add(source)
        return UnusualSensor(
            hass, coordinator, f"{prefix}{source}", entity_id, renamed.get(entity_id, entity_id)
        )

    @callback
    def _add_new() -> None:
        answered = coordinator.data or {}
        new = [
            _sensor(source)
            for source, entity_id in sources.items()
            if source not in known and tag_key(renamed.get(entity_id, entity_id)) in answered
        ]
        if new:
            async_add_entities(new)

    # Those of an earlier run come back at once, unavailable until the first
    # answer, rather than as entries with nothing behind them.
    async_add_entities([_sensor(source) for source in sorted(made_before)])
    entry.async_on_unload(coordinator.async_add_listener(_add_new))
    # In the background: setup, and with it the readings, waits for nothing here.
    entry.async_create_background_task(
        hass, coordinator.async_refresh(), f"{DOMAIN} unusual hours"
    )


def any_shown(registry: er.EntityRegistry, entry_id: str) -> bool:
    """Whether any Unusual sensor of the entry is enabled."""
    prefix = f"{entry_id}{UNIQUE_ID_PART}"
    return any(
        existing.domain == BINARY_SENSOR_DOMAIN
        and existing.unique_id.startswith(prefix)
        and not existing.disabled
        for existing in er.async_entries_for_config_entry(registry, entry_id)
    )


def source_name(hass: HomeAssistant, entity_id: str) -> str:
    """What Home Assistant calls the source: by its state, else by the registry, else its id."""
    state = hass.states.get(entity_id)
    if state is not None:
        return state.name
    registered = er.async_get(hass).async_get(entity_id)
    if registered is None:
        return entity_id
    name = registered.name or registered.original_name
    if registered.has_entity_name and registered.device_id:
        # As Home Assistant puts such a name together: the device's, then the entity's.
        device = dr.async_get(hass).async_get(registered.device_id)
        device_name = (device.name_by_user or device.name) if device else None
        if device_name:
            name = f"{device_name} {name}" if name else device_name
    return name or entity_id


class UnusualSensor(CoordinatorEntity[UnusualCoordinator], BinarySensorEntity):
    """Whether one tag's latest finished hour was outside what is normal for it."""

    _attr_device_class = BinarySensorDeviceClass.PROBLEM
    _attr_entity_registry_enabled_default = False
    _attr_has_entity_name = True
    _attr_translation_key = "unusual"

    def __init__(
        self,
        hass: HomeAssistant,
        coordinator: UnusualCoordinator,
        unique_id: str,
        source_entity_id: str,
        tag: str,
    ) -> None:
        super().__init__(coordinator)
        self._tag = tag_key(tag)
        self._attr_unique_id = unique_id
        self._source = source_entity_id
        self._attr_translation_placeholders = {"name": source_name(hass, source_entity_id)}
        # Suggested, and the same in every language; the registry keeps what
        # it was given the first time.
        self.entity_id = f"{BINARY_SENSOR_DOMAIN}.{split_entity_id(source_entity_id)[1]}_unusual"

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        self.async_on_remove(
            async_track_state_change_event(self.hass, [self._source], self._source_changed)
        )

    @callback
    def _source_changed(self, event: Event) -> None:
        """The source got its state, or a new name: this one's name follows."""
        if event.data.get("new_state") is None:
            return
        name = source_name(self.hass, self._source)
        if name == self._attr_translation_placeholders["name"]:
            return
        self._attr_translation_placeholders = {"name": name}
        # Home Assistant keeps the name it worked out the first time, and
        # drops it only when _attr_name is set, which a translated name never
        # is. Dropping it here has the new placeholder read; where a Home
        # Assistant keeps it elsewhere this does nothing, and the name is
        # right again from the next reload (tests/test_unusual.py holds it).
        self.__dict__.pop("name", None)
        self.async_write_ha_state()

    @property
    def _hour(self) -> UnusualHour | None:
        return (self.coordinator.data or {}).get(self._tag)

    @property
    def available(self) -> bool:
        return super().available and self._hour is not None

    @property
    def is_on(self) -> bool | None:
        hour = self._hour
        return None if hour is None else hour.unusual

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        hour = self._hour
        if hour is None:
            return {}
        attributes: dict[str, Any] = {
            "value": hour.value,
            "unit": hour.unit,
            "low": hour.low,
            "high": hour.high,
            "normal_low": hour.normal_low,
            "normal_high": hour.normal_high,
            "hour": hour.hour_start.isoformat(),
            "hour_end": hour.hour_end.isoformat(),
            "side": hour.side,
            "reasons": list(hour.reasons),
            "held": hour.held,
        }
        if hour.outdoor_temperature is not None:
            attributes["outdoor_temperature"] = hour.outdoor_temperature
        return attributes
