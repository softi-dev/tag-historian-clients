"""Quota, delivery and history-import sensors.

Not one number is invented here: the two quota sensors read
``GET /api/usage/limits`` and ``GET /api/usage/daily`` through the coordinator,
the delivery sensors read the forwarder's own counters, and the import sensor
reads what the history import has been told by the API.

The delivery sensors exist so that "every reading that does not arrive moves a
counter" is true in Home Assistant's own idiom, the same invariant the
Sparkplug collector's health line has. A drop nobody can see is
indistinguishable from a sensor that stopped reporting.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
    SensorStateClass,
)
from homeassistant.const import EntityCategory
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .api import QuotaSnapshot
from .const import DOMAIN, SIGNAL_IMPORT_UPDATED
from .coordinator import QuotaCoordinator
from .forwarder import MAX_UNSTORABLE_NAMES, ForwarderStats
from .importer import STATUSES

if TYPE_CHECKING:
    from . import TagHistorianConfigEntry


@dataclass(frozen=True, kw_only=True)
class QuotaSensorDescription(SensorEntityDescription):
    """A sensor whose value is read straight out of the API snapshot."""

    value_fn: Callable[[QuotaSnapshot], int]
    attributes_fn: Callable[[QuotaSnapshot], dict[str, Any]]


@dataclass(frozen=True, kw_only=True)
class DeliverySensorDescription(SensorEntityDescription):
    """A sensor whose value is a local counter."""

    value_fn: Callable[[ForwarderStats], int]
    # What it says beside what all of them say.
    attributes_fn: Callable[[ForwarderStats], dict[str, Any]] = lambda _stats: {}


def _signs_of_life(stats: ForwarderStats) -> dict[str, Any]:
    """That Home Assistant is there while a production line stands still (sign_of_life.py).

    How many times that was said since Home Assistant started, and why it is not
    when it would be time for it. And which entities Tag Historian has been told
    are lost, of those a production line goes by (loss.py). No readings, so not
    in what was sent. On one sensor only: the count moves every minute, and Home
    Assistant writes a state down each time of every sensor that has it.
    """
    return {
        "signs_of_life": stats.signs_of_life,
        "no_sign_of_life_because": stats.no_sign_of_life or None,
        "told_as_lost": stats.told_as_lost,
    }


QUOTA_SENSORS: tuple[QuotaSensorDescription, ...] = (
    QuotaSensorDescription(
        key="tags_used",
        name="Tag Historian tags used",
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda q: q.current_tag_count,
        attributes_fn=lambda q: {
            "tag_limit": q.tag_limit,
            "tags_available": q.tags_available,
        },
    ),
    QuotaSensorDescription(
        key="readings_today",
        name="Tag Historian readings today",
        state_class=SensorStateClass.TOTAL_INCREASING,
        value_fn=lambda q: q.measurements_today,
        attributes_fn=lambda q: {
            "readings_per_day_limit": q.measurements_per_day_limit,
        },
    ),
)

DELIVERY_SENSORS: tuple[DeliverySensorDescription, ...] = (
    DeliverySensorDescription(
        key="readings_sent",
        name="Tag Historian readings sent",
        entity_category=EntityCategory.DIAGNOSTIC,
        state_class=SensorStateClass.TOTAL_INCREASING,
        value_fn=lambda s: s.sent,
        attributes_fn=_signs_of_life,
    ),
    DeliverySensorDescription(
        key="readings_queued",
        name="Tag Historian readings queued",
        entity_category=EntityCategory.DIAGNOSTIC,
        state_class=SensorStateClass.MEASUREMENT,
        value_fn=lambda s: s.queued,
    ),
    DeliverySensorDescription(
        key="readings_dropped",
        name="Tag Historian readings dropped",
        entity_category=EntityCategory.DIAGNOSTIC,
        state_class=SensorStateClass.TOTAL_INCREASING,
        # Every way a reading the user asked for can fail to become history,
        # added up: from the outside they are one question, "how much did not
        # arrive". The breakdown is on the attributes for anyone who needs to
        # tell them apart. Throttled readings are deliberately NOT in here -
        # the user configured those away on purpose - and they are on the
        # attributes so nobody has to guess.
        value_fn=lambda s: (
            s.dropped_quota
            + s.dropped_overflow
            + s.dropped_shutdown
            + s.dropped_inflight
            + s.dropped_not_numeric
            + s.dropped_ahead
        ),
    ),
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: TagHistorianConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the sensors for one account."""
    data = entry.runtime_data
    entities: list[SensorEntity] = [
        QuotaSensor(data.coordinator, entry, description)
        for description in QUOTA_SENSORS
    ]
    entities += [
        DeliverySensor(entry, description) for description in DELIVERY_SENSORS
    ]
    entities.append(ImportSensor(entry))
    async_add_entities(entities)


class QuotaSensor(CoordinatorEntity[QuotaCoordinator], SensorEntity):
    """A number the API reported."""

    entity_description: QuotaSensorDescription
    _attr_should_poll = False

    def __init__(
        self,
        coordinator: QuotaCoordinator,
        entry: TagHistorianConfigEntry,
        description: QuotaSensorDescription,
    ) -> None:
        super().__init__(coordinator)
        self.entity_description = description
        self._attr_unique_id = f"{entry.entry_id}_{description.key}"

    @property
    def native_value(self) -> int | None:
        if self.coordinator.data is None:
            return None
        return self.entity_description.value_fn(self.coordinator.data)

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        if self.coordinator.data is None:
            return {}
        return self.entity_description.attributes_fn(self.coordinator.data)


class DeliverySensor(SensorEntity):
    """A counter this integration keeps itself."""

    entity_description: DeliverySensorDescription
    # Polled, and cheaply: the counters live in memory in the same process, and
    # pushing an update per forwarded reading would put a state write on the
    # hot path of the thing being measured.
    _attr_should_poll = True
    # Nobody looks back at it, and with it every minute of a line that stands
    # would be a new set of attributes in Home Assistant's own recorder.
    _unrecorded_attributes = frozenset({"signs_of_life"})

    def __init__(
        self,
        entry: TagHistorianConfigEntry,
        description: DeliverySensorDescription,
    ) -> None:
        self.entity_description = description
        self._entry = entry
        self._attr_unique_id = f"{entry.entry_id}_{description.key}"

    @property
    def native_value(self) -> int:
        return self.entity_description.value_fn(self._entry.runtime_data.forwarder.stats)

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        stats = self._entry.runtime_data.forwarder.stats
        return {
            "dropped_over_quota": stats.dropped_quota,
            "dropped_queue_overflow": stats.dropped_overflow,
            "dropped_rate_limited": stats.dropped_throttled,
            "dropped_on_shutdown": stats.dropped_shutdown,
            "dropped_mid_write": stats.dropped_inflight,
            "dropped_not_a_number": stats.dropped_not_numeric,
            # Refused for being stamped too far ahead of Tag Historian's clock:
            # this machine's clock or time zone is wrong, and no plan helps.
            "dropped_ahead_of_clock": stats.dropped_ahead,
            # Naming them is the point: "3 readings could not be stored" sends
            # somebody hunting, "sensor.house_mode could not be stored" is a
            # decision they can make in ten seconds.
            #
            # COPIED, both of them. Home Assistant snapshots a state and keeps
            # it until the next update; handing it the forwarder's own list
            # hands it a list that goes on changing afterwards. What that
            # looked like was a published state carrying a populated
            # entities_storing_nothing beside dropped_not_a_number=0 - the
            # names had arrived after the number was written, in a state
            # object that is supposed to be one consistent moment.
            "entities_storing_nothing": stats.unstorable_entities[:MAX_UNSTORABLE_NAMES],
            "refused_tags": list(stats.refused_tags),
            "last_error": stats.last_error,
            # Not losses: readings read back from the recorder to fill a gap,
            # and readings saved at the last stop and sent after it. Here so
            # that a counter that moved has the story of what happened next
            # beside it.
            "backfilled_from_recorder": stats.backfilled,
            "gaps_not_read_back": stats.gaps_not_read,
            "restored_after_restart": stats.restored,
        } | self.entity_description.attributes_fn(stats)


class ImportSensor(SensorEntity):
    """Where the history import is: idle, running, finished or stopped, and the numbers.

    Pushed, not polled: it changes once a batch, and the importer says when.
    """

    _attr_should_poll = False
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options = STATUSES
    # The sensor's NAME stays as it is, in every language: the dialogs, the
    # cards and the README point at it by that name, and an entity id made
    # from a translated one would differ from install to install. What it
    # reads - idle, running, finished, stopped - is translated where it is
    # shown (entity.sensor.history_import.state in translations/); the state
    # itself, which automations compare against, is the English word.
    _attr_name = "Tag Historian history import"
    _attr_translation_key = "history_import"

    def __init__(self, entry: TagHistorianConfigEntry) -> None:
        self._entry = entry
        self._attr_unique_id = f"{entry.entry_id}_history_import"

    async def async_added_to_hass(self) -> None:
        self.async_on_remove(
            async_dispatcher_connect(
                self.hass,
                SIGNAL_IMPORT_UPDATED.format(entry_id=self._entry.entry_id),
                self._updated,
            )
        )

    @callback
    def _updated(self) -> None:
        self.async_write_ha_state()

    @property
    def native_value(self) -> str:
        return self._entry.runtime_data.importer.progress.status

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        progress = self._entry.runtime_data.importer.progress
        return {
            # "statistics" while Home Assistant's long-term statistics go in,
            # "readings" while the recorder's readings do (importer.py).
            "phase": progress.phase or None,
            "entities": len(progress.entities),
            "entities_done": len(progress.done),
            "current_entity": progress.current,
            "hours_stored": progress.hours_stored,
            "hours_skipped": progress.hours_skipped,
            "statistics_stopped_because": progress.statistics_stop_reason or None,
            "imported_from": progress.since,
            "readings_imported": progress.stored,
            "readings_already_there": progress.duplicates,
            "readings_in_deadband": progress.compressed,
            "readings_outside_window": progress.outside_window,
            "readings_refused": progress.refused,
            "readings_already_live": progress.not_history,
            "refused_tags": list(progress.refused_tags),
            "import_allowance_left": progress.allowance_remaining,
            "stopped_because": progress.stop_reason or None,
            "finished_at": progress.finished_at,
        }


# Referenced by the entity ids the platform generates; kept here so a rename
# has to pass through one place.
PLATFORM_DOMAIN = DOMAIN
