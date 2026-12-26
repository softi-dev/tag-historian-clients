"""The new entity fitted while the old one was still there, and a recorder that keeps everything."""

# ruff: noqa: F811
from __future__ import annotations

from types import SimpleNamespace

from homeassistant.const import STATE_UNAVAILABLE
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util

from custom_components.tag_historian import async_get_stats, history

from .test_persistence import recorder  # noqa: F401 - the fixture is used by name
from .test_replaced_no_loss import (
    NEW_TAG,
    OLD_TAG,
    TagHistorian,
    answer_yes,
    loaded,  # noqa: F401 - the fixture is used by name
    nothing_dropped,
    report,
    server,  # noqa: F401 - the fixture is used by name
    wait,
)
from .test_replaced_stretch import TRANSLATIONS_DIR, a_new_meter, measured
from .test_replacements import make_entry, register, remove, watch


async def _old_meter_with_101_delivered(hass, loaded, freezer, recorder, server):
    old = register(hass, "old_meter")
    entry = await loaded(make_entry(hass, [old]))
    await watch(hass, entry).async_scan()
    await report(hass, freezer, old, 101)
    recorder.record(old, "101", dt_util.utcnow())
    await wait(hass, freezer, 2)
    assert server.values(OLD_TAG) == [100.0, 101.0]
    return entry, old


async def test_a_successor_fitted_before_the_old_one_was_marked_unavailable_loses_nothing(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer, recorder
) -> None:
    entry, old = await _old_meter_with_101_delivered(hass, loaded, freezer, recorder, server)

    new = await a_new_meter(hass, freezer, recorder)  # an hour after the 101; reads 3
    await measured(hass, freezer, recorder, new, 4)
    await measured(hass, freezer, recorder, new, 5)
    await wait(hass, freezer, 20 * 3600)
    hass.states.async_set(old, STATE_UNAVAILABLE)  # the timeout, 21 h after its last reading
    await hass.async_block_till_done()
    await watch(hass, entry).async_scan()
    await measured(hass, freezer, recorder, new, 6, seconds=3600)
    await wait(hass, freezer, 7 * 3600)

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)
    await wait(hass, freezer, 5)

    stats = async_get_stats(hass, entry.entry_id)
    assert (server.values(NEW_TAG), stats.gaps_not_read) == ([100.0, 101.0, 3.0, 4.0, 5.0, 6.0], 0), (
        "21 hours of the new sensor are in the recorder, newer than anything of the old "
        "one, and are neither sent nor counted"
    )
    nothing_dropped(hass, entry)


async def test_a_successor_fitted_before_the_dead_old_one_was_deleted_loses_nothing(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer, recorder, monkeypatch
) -> None:
    entry, old = await _old_meter_with_101_delivered(hass, loaded, freezer, recorder, server)

    new = await a_new_meter(hass, freezer, recorder)
    await measured(hass, freezer, recorder, new, 4)
    await measured(hass, freezer, recorder, new, 5)
    await wait(hass, freezer, 3 * 3600)
    remove(hass, old)
    removed = dt_util.utcnow()

    async def _last_recorded(hass: HomeAssistant, entity_id: str):
        return removed if entity_id == old else None

    monkeypatch.setattr(
        "custom_components.tag_historian.replacements.async_last_recorded", _last_recorded
    )
    await wait(hass, freezer, 60)
    await measured(hass, freezer, recorder, new, 6, seconds=3600)
    await wait(hass, freezer, 600)

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)
    await wait(hass, freezer, 5)

    stats = async_get_stats(hass, entry.entry_id)
    assert (server.values(NEW_TAG), stats.gaps_not_read) == ([100.0, 101.0, 3.0, 4.0, 5.0, 6.0], 0)
    nothing_dropped(hass, entry)


async def test_an_old_one_that_went_on_reporting_beside_its_successor_is_where_the_stretch_begins(
    hass: HomeAssistant, server: TagHistorian, loaded, freezer, recorder
) -> None:
    """Side by side for a while: the one history goes on from the old one's last reading, in order."""
    entry, old = await _old_meter_with_101_delivered(hass, loaded, freezer, recorder, server)

    new = await a_new_meter(hass, freezer, recorder)
    await measured(hass, freezer, recorder, new, 4)
    await report(hass, freezer, old, 102, seconds=600)  # the old one, after the new one's 4
    await wait(hass, freezer, 2)
    assert server.values(OLD_TAG) == [100.0, 101.0, 102.0]
    await measured(hass, freezer, recorder, new, 5)
    hass.states.async_set(old, STATE_UNAVAILABLE)
    await hass.async_block_till_done()
    await watch(hass, entry).async_scan()
    await measured(hass, freezer, recorder, new, 6, seconds=3600)
    await wait(hass, freezer, 7 * 3600)

    await answer_yes(hass, entry, old, new)
    await wait(hass, freezer, 5)
    await wait(hass, freezer, 5)

    stats = async_get_stats(hass, entry.entry_id)
    assert (server.values(NEW_TAG), stats.gaps_not_read) == ([100.0, 101.0, 102.0, 5.0, 6.0], 0), (
        "3 and 4 are older than the old one's 102, and are not put behind it"
    )
    nothing_dropped(hass, entry)


def test_the_readme_says_where_the_stretch_begins() -> None:
    readme = (TRANSLATIONS_DIR.parents[2] / "README.md").read_text(encoding="utf-8")
    section = " ".join(readme.split("## When you replace a device")[1].split("\n## ")[0].split())

    assert "between the old one's last reading and your answer" in section
    assert "while the old one was still listed" in section
    assert "when the integration first found it gone" not in section, "what the first b2 text said"


async def test_a_recorder_that_never_purges_is_not_said_to_keep_ten_days(
    hass: HomeAssistant, recorder, monkeypatch
) -> None:
    monkeypatch.setattr(
        "homeassistant.components.recorder.get_instance",
        lambda hass: SimpleNamespace(keep_days=10, auto_purge=False),
    )
    assert history.recorder_keep_days(hass) is None
