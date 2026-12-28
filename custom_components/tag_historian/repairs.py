"""Surface write-path failures where the user can act on them.

Four things can stop readings reaching Tag Historian, and they are four
different problems with four different fixes. Lumping them into one "cannot
write" notification would be the same mistake the built-in influxdb
integration makes by having only one failure mode.

    revoked key      -> NOT an issue here. ``ConfigEntryAuthFailed`` sends the
                        entry to Home Assistant's own reauth card, which is the
                        only screen that can accept a replacement key.
    tag quota (422)  -> fixable. The fix flow reopens the entity picker so the
                        user can deselect down to their allowance. This is the
                        one failure a dialog can genuinely repair.
    daily quota (429)-> not fixable in a dialog. The answers are "wait for the
                        reset" and "upgrade", neither of which belongs in a
                        Home Assistant form. Says which, and links pricing.
    forbidden (403)  -> not fixable here either, and the API's body is already
                        written for a person to read, so it is quoted verbatim.
    back-pressure    -> Tag Historian unable to take writes for a while, not
      (429) and 503     the user's problem: its write buffer busy or full, or
                        - a 503 too - a key it could not CHECK just now, which
                        says nothing about the key (a key checked and refused
                        is a 401, above). Shares the "unavailable" card and is
                        not raised at all below half an hour. A blip that
                        clears itself is not something to wake anyone for.

Two of those are 429s and they must never be confused. Only the middleware's
"daily measurement quota exceeded" is about the account's allowance; the
controller's "write buffer fair-share exceeded" is Tag Historian being busy.
The card for the first names a billing limit and links the pricing page, so
sending the second one there is this code inventing a reason to charge more.

Every one of them is cleared on the next clean 204. An issue that outlives its cause
teaches people to ignore the repairs panel.

One more card is not about the write path at all, and is not cleared by a 204:
an entity that was renamed in Home Assistant, whose tag has not been renamed in
Tag Historian. It offers to carry the history over to the new name, or to start
a new tag; until it is answered, the readings go on into the old tag, so
nothing is lost while it waits (renames.py).

And one is an offer rather than a problem: "Bring the years Home Assistant
already has", for an entry set up before the setup asked whether to (const.py
CONF_IMPORT_ON_SETUP). Its fix starts the history import - the long-term
statistics, then the recorded readings - for every entity the entry keeps
history for. It is raised once: an entry that has brought them once, by this
card or any other way, is not asked again, and dismissing it is an answer
Home Assistant keeps.

A second offer is a module of its own (replacements.py): a device replaced in
Home Assistant, whose old entity's years can be kept under the new one.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import voluptuous as vol
from homeassistant.components.repairs import ConfirmRepairFlow, RepairsFlow
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.data_entry_flow import FlowResult
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.selector import (
    EntitySelector,
    EntitySelectorConfig,
)
from homeassistant.util import dt as dt_util

from .api import LineageOutcome
from .const import (
    CONF_ENTITIES,
    CONF_HOST,
    CONF_SEND_AS,
    DOCS_URL,
    DOMAIN,
    ISSUE_BRING_YEARS,
    ISSUE_DAILY_QUOTA,
    ISSUE_ENTITY_RENAMED,
    ISSUE_NOT_REACHED,
    ISSUE_SERVICE_UNAVAILABLE,
    ISSUE_TAG_QUOTA,
    ISSUE_WRITE_FORBIDDEN,
    PRICING_URL,
    SERVICE_UNAVAILABLE_ISSUE_AFTER_SECONDS,
)
from .renames import (
    async_carry_history,
    async_stop_carrying,
    renamed_placeholders,
    send_as,
)
from .words import async_load_words, words

# Issue ids are per config entry: two Tag Historian accounts on one Home
# Assistant must be able to be over quota independently.
_WRITE_ISSUES = (
    ISSUE_TAG_QUOTA,
    ISSUE_DAILY_QUOTA,
    ISSUE_WRITE_FORBIDDEN,
    ISSUE_SERVICE_UNAVAILABLE,
)


def issue_id(entry: ConfigEntry, kind: str) -> str:
    return f"{kind}_{entry.entry_id}"


def _quota_placeholders(hass: HomeAssistant, entry: ConfigEntry) -> dict[str, str]:
    """Tag counts for the issue text - from the API, never from this package.

    Falls back to "?" rather than to a guess. A repair dialog that invents
    "5 of 5" for an account that is actually on 50 is worse than one that
    admits it has not polled yet.
    """
    # getattr on the entry itself, not just on runtime_data: an entry that is
    # not fully loaded has no runtime_data attribute at all, and an issue that
    # fails to appear because reading its own placeholders raised is the worst
    # possible failure for a mechanism whose whole job is to be visible.
    runtime = getattr(entry, "runtime_data", None)
    coordinator = getattr(runtime, "coordinator", None)
    snapshot = getattr(coordinator, "data", None)
    if snapshot is None:
        return {"tag_count": "?", "tag_limit": "?"}
    return {
        "tag_count": str(snapshot.current_tag_count),
        "tag_limit": str(snapshot.tag_limit),
    }


@callback
def async_raise_tag_quota_issue(
    hass: HomeAssistant,
    entry: ConfigEntry,
    refused_tags: list[str],
    dropped_points: int,
) -> None:
    """422: some points were refused because they needed a new tag."""
    placeholders = _quota_placeholders(hass, entry)
    # Prose-scraped from the 422 body, so it can legitimately be empty. Say so
    # rather than rendering an empty bullet list.
    placeholders["refused_tags"] = (
        ", ".join(refused_tags) if refused_tags else words(hass).say("refused_tags_unnamed")
    )
    # Readings, not tags. The card used to describe the tag names as though
    # they were the things that were lost, which understates it by however many
    # readings each refused entity had produced in the batch.
    placeholders["dropped_points"] = str(dropped_points)

    ir.async_create_issue(
        hass,
        DOMAIN,
        issue_id(entry, ISSUE_TAG_QUOTA),
        is_fixable=True,
        is_persistent=False,
        severity=ir.IssueSeverity.ERROR,
        translation_key=ISSUE_TAG_QUOTA,
        translation_placeholders=placeholders,
        learn_more_url=PRICING_URL,
        data={"entry_id": entry.entry_id},
    )


def time_of_day(seconds: float) -> str:
    """The time where Home Assistant is when the allowance starts over, in so many seconds: "01:00".

    The card stands for hours. "In about 10 hours" was right when it was
    raised and wrong an hour later.

    It starts over at midnight, UTC, so it is the one nearest to what the answer
    says. That answer is a moment old by now. And after a power cut the clock may
    be hours off when it comes, and be put right a minute later: the card would
    name a wrong time until then. In UTC first: the clocks may go forward or back
    before that midnight.
    """
    noon = dt_util.utcnow() + timedelta(seconds=seconds, hours=12)
    midnight = noon.replace(hour=0, minute=0, second=0, microsecond=0)
    return f"{dt_util.as_local(midnight):%H:%M}"


@callback
def async_raise_daily_quota_issue(
    hass: HomeAssistant, entry: ConfigEntry, retry_after: int
) -> None:
    """The daily-quota 429: the account's reading allowance for today is spent.

    Raised ONLY for QuotaEnforcementMiddleware's 429. The write buffer's 429
    carries the same status code and is not a billing fact at all; routing it
    here produced a card that told a customer their allowance was gone and
    linked them at a larger plan, five seconds into a blip of our own making.
    """
    ir.async_create_issue(
        hass,
        DOMAIN,
        issue_id(entry, ISSUE_DAILY_QUOTA),
        is_fixable=False,
        is_persistent=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key=ISSUE_DAILY_QUOTA,
        translation_placeholders={"time": time_of_day(retry_after)},
        learn_more_url=PRICING_URL,
    )


@callback
def async_raise_forbidden_issue(
    hass: HomeAssistant, entry: ConfigEntry, message: str
) -> None:
    """403/402: a valid key that is not allowed to write right now."""
    ir.async_create_issue(
        hass,
        DOMAIN,
        issue_id(entry, ISSUE_WRITE_FORBIDDEN),
        is_fixable=False,
        is_persistent=False,
        severity=ir.IssueSeverity.ERROR,
        translation_key=ISSUE_WRITE_FORBIDDEN,
        # Verbatim. The API already tells the user which of the two causes it
        # is and exactly what to do; rewording it here would create a fifth
        # customer-facing surface that can drift away from the code.
        translation_placeholders={"message": message or words(hass).say("no_reason_given")},
    )


@callback
def async_maybe_raise_unavailable_issue(
    hass: HomeAssistant, entry: ConfigEntry, failing_for_seconds: float
) -> None:
    """503 and the write-buffer 429: Tag Historian unable to take writes. Quiet unless it persists.

    A 503 is either the write buffer full or a key Tag Historian could not
    check just now; the 429 is the buffer refusing this account's share for
    a few seconds. Says nothing about plans, allowances or upgrading, or
    about the key, because none of the answers that land here has anything
    to do with any of them.
    """
    if failing_for_seconds < SERVICE_UNAVAILABLE_ISSUE_AFTER_SECONDS:
        return

    ir.async_create_issue(
        hass,
        DOMAIN,
        issue_id(entry, ISSUE_SERVICE_UNAVAILABLE),
        is_fixable=False,
        is_persistent=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key=ISSUE_SERVICE_UNAVAILABLE,
        translation_placeholders={
            "minutes": str(int(failing_for_seconds // 60)),
        },
    )


@callback
def async_maybe_raise_not_reached_issue(
    hass: HomeAssistant, entry: ConfigEntry, for_seconds: float
) -> None:
    """Not reached once since the start: the entry is loaded, holds its readings and sends nothing.

    Nothing is written meanwhile, so nothing of the write path can say so - and
    a mistyped host, a broken DNS or a firewall would look like an integration
    that works.
    """
    if for_seconds < SERVICE_UNAVAILABLE_ISSUE_AFTER_SECONDS:
        return

    ir.async_create_issue(
        hass,
        DOMAIN,
        issue_id(entry, ISSUE_NOT_REACHED),
        is_fixable=False,
        is_persistent=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key=ISSUE_NOT_REACHED,
        translation_placeholders={
            "host": str(entry.data.get(CONF_HOST, "")),
            "minutes": str(int(for_seconds // 60)),
        },
    )


@callback
def async_clear_not_reached_issue(hass: HomeAssistant, entry: ConfigEntry) -> None:
    ir.async_delete_issue(hass, DOMAIN, issue_id(entry, ISSUE_NOT_REACHED))


@callback
def async_clear_daily_quota_issue(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """The time it names has come, or there is room before that.

    One that somebody has chosen to ignore is not shown, and stays until a
    reading is taken: Home Assistant forgets with the card that it is ignored,
    and the next refusal would bring it back.
    """
    issue = ir.async_get(hass).async_get_issue(DOMAIN, issue_id(entry, ISSUE_DAILY_QUOTA))
    if issue is not None and issue.dismissed_version is None:
        ir.async_delete_issue(hass, DOMAIN, issue.issue_id)


@callback
def async_clear_unavailable_issue(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """It has answered with something else than that it is too busy."""
    ir.async_delete_issue(hass, DOMAIN, issue_id(entry, ISSUE_SERVICE_UNAVAILABLE))


@callback
def async_clear_write_issues(
    hass: HomeAssistant, entry: ConfigEntry, *, tags: bool = True
) -> None:
    """A clean write means none of the four problems is still true.

    Without ``tags`` the one about them stays: a write that is taken in part
    disproves the other three, which all say that nothing is.
    """
    for kind in _WRITE_ISSUES:
        if tags or kind != ISSUE_TAG_QUOTA:
            ir.async_delete_issue(hass, DOMAIN, issue_id(entry, kind))


@callback
def async_raise_bring_years_issue(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Offer the history Home Assistant already has.

    To an entry set up before the question was asked, or to any entry whose
    import met a Tag Historian that could not take the statistics yet
    (__init__._async_bring_years). Raised again at every load until it is answered, which costs nothing:
    the registry keeps one issue per id, and keeps a dismissal.
    """
    ir.async_create_issue(
        hass,
        DOMAIN,
        issue_id(entry, ISSUE_BRING_YEARS),
        is_fixable=True,
        is_persistent=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key=ISSUE_BRING_YEARS,
        translation_placeholders={"account": entry.title},
        learn_more_url=f"{DOCS_URL}#import-history",
        data={"entry_id": entry.entry_id},
    )


@callback
def async_clear_bring_years_issue(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """The years are on their way, by this card or another door."""
    ir.async_delete_issue(hass, DOMAIN, issue_id(entry, ISSUE_BRING_YEARS))


class TagQuotaRepairFlow(RepairsFlow):
    """Reopen the entity picker so the user can deselect down to budget."""

    def __init__(self, entry: ConfigEntry) -> None:
        self._entry = entry

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        return await self.async_step_confirm()

    async def async_step_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        current: list[str] = list(self._entry.options.get(CONF_ENTITIES, []))

        if user_input is not None:
            chosen = list(user_input[CONF_ENTITIES])
            self.hass.config_entries.async_update_entry(
                self._entry,
                options={
                    **self._entry.options,
                    CONF_ENTITIES: chosen,
                    # An entity no longer selected sends nothing, under any name.
                    CONF_SEND_AS: {
                        entity_id: history
                        for entity_id, history in send_as(self._entry.options).items()
                        if entity_id in chosen
                    },
                },
            )
            # The issue describes a state that the new selection may have just
            # ended. Clear it and let the next write decide whether it is true
            # again - guessing here would either leave a stale card or hide a
            # real problem.
            async_clear_write_issues(self.hass, self._entry)
            await self.hass.config_entries.async_reload(self._entry.entry_id)
            return self.async_create_entry(title="", data={})

        return self.async_show_form(
            step_id="confirm",
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_ENTITIES, default=current): EntitySelector(
                        EntitySelectorConfig(multiple=True, include_entities=current)
                    )
                }
            ),
        )


class EntityRenamedRepairFlow(RepairsFlow):
    """An entity was renamed in Home Assistant: carry its history over, or not.

    Two choices, and the card says what each does. Carrying it over renames
    the tag in Tag Historian (or merges it into the tag the new name has
    already) - nothing is copied, the history reads under the new name, and
    the readings go under the new name from then on. Not carrying it over
    sends the readings under the new name from now on as a new tag, and leaves
    the history where it is, under the old one.
    """

    def __init__(
        self, entry: ConfigEntry, entity_id: str, history: str, merge: bool, refusal: str
    ) -> None:
        self._entry = entry
        self._entity_id = entity_id
        self._history = history
        self._merge = merge
        # What Tag Historian said when it was asked automatically and refused,
        # so the card does not offer as new a choice that has been tried.
        self._refusal = refusal

    def _placeholders(self) -> dict[str, str]:
        return renamed_placeholders(
            words(self.hass), self._entity_id, self._history, self._refusal or None
        )

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        if self._merge:
            return await self.async_step_merge_choice()
        return await self.async_step_rename_choice()

    # The two menus are steps of their own: Home Assistant's flow manager
    # refuses to show a menu or a form whose step id has no async_step_ method
    # ("Handler ... doesn't support step ..."), and the card then cannot be
    # opened from the Repairs page at all.
    async def async_step_merge_choice(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        return self.async_show_menu(
            step_id="merge_choice",
            menu_options=["merge_tags", "keep_apart"],
            description_placeholders=self._placeholders(),
        )

    async def async_step_rename_choice(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        return self.async_show_menu(
            step_id="rename_choice",
            menu_options=["rename_tag", "new_tag"],
            description_placeholders=self._placeholders(),
        )

    async def async_step_rename_tag(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        return await self._carry()

    async def async_step_merge_tags(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        return await self._carry()

    async def _carry(self) -> FlowResult:
        result = await async_carry_history(
            self.hass, self._entry, self._entity_id, self._history, merge=self._merge
        )
        if result.outcome in (LineageOutcome.DONE, LineageOutcome.NOT_FOUND):
            return self.async_create_entry(data={})
        if result.outcome is LineageOutcome.UNAVAILABLE:
            # Nothing changed, and nothing is lost meanwhile: the readings go
            # on into the old tag. The card stays for another try.
            return self.async_abort(reason="carry_unavailable")
        return self.async_abort(
            reason="carry_refused",
            description_placeholders={
                "message": result.message or words(self.hass).say("no_reason_given")
            },
        )

    async def async_step_new_tag(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        # own_tag: the history stays under the old name, as the card says -
        # including against the history import, which would otherwise read it
        # from the new id Home Assistant moved it to (renames.own_tag_since).
        async_stop_carrying(self.hass, self._entry, self._entity_id, own_tag=True)
        return self.async_create_entry(data={})

    async def async_step_keep_apart(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        # Until now the readings went on into the old tag, as for a rename
        # (renames.py: one rule for everything undecided, so a merge that
        # could not be asked for can be asked again). Kept apart, they go
        # under the new name, into the tag it has, from now on - and the
        # history import leaves the entity alone, as for a new tag.
        async_stop_carrying(self.hass, self._entry, self._entity_id, own_tag=True)
        return self.async_create_entry(data={})


class BringYearsRepairFlow(RepairsFlow):
    """Start bringing the history Home Assistant already has: statistics, then readings."""

    def __init__(self, entry: ConfigEntry) -> None:
        self._entry = entry

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        return await self.async_step_confirm()

    async def async_step_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> FlowResult:
        if user_input is None:
            return self.async_show_form(
                step_id="confirm",
                data_schema=vol.Schema({}),
                description_placeholders={"account": self._entry.title},
            )

        # Late import: the package's __init__ imports this module.
        from homeassistant.config_entries import ConfigEntryState
        from homeassistant.exceptions import HomeAssistantError

        from . import async_start_import

        if self._entry.state is not ConfigEntryState.LOADED:
            return self.async_abort(reason="not_loaded")
        if self._entry.runtime_data.importer.running:
            return self.async_abort(reason="import_running")
        try:
            await async_start_import(
                self.hass,
                self._entry,
                list(self._entry.options.get(CONF_ENTITIES, [])),
                None,
                statistics=True,
            )
        except HomeAssistantError as err:
            # The same refusals as the action's and the options dialog's,
            # under the same keys. The card stays, for another try.
            return self.async_abort(
                reason=err.translation_key or "import_cannot_connect",
                description_placeholders=err.translation_placeholders,
            )
        return self.async_create_entry(data={})


async def async_create_fix_flow(
    hass: HomeAssistant,
    issue_id_: str,
    data: dict[str, str | int | float | None] | None,
) -> RepairsFlow:
    """Home Assistant's entry point for a fixable issue."""
    # The cards' flows quote what Tag Historian answered, in words that are
    # put together here (words.py); a card can be opened before its entry has
    # been set up, so they are loaded here too.
    await async_load_words(hass)
    entry_id = (data or {}).get("entry_id")
    entry = (
        hass.config_entries.async_get_entry(str(entry_id)) if entry_id else None
    )
    if entry is None:
        # The entry was removed while the card was on screen. Confirming is
        # then the only honest option - there is nothing left to reconfigure.
        return ConfirmRepairFlow()
    if issue_id_.startswith(f"{ISSUE_BRING_YEARS}_"):
        return BringYearsRepairFlow(entry)
    # Late import: replacements.py reads this module's neighbours, and its
    # card and flow are its own (see its docstring).
    from .replacements import ISSUE_ENTITY_REPLACED, EntityReplacedRepairFlow

    if issue_id_.startswith(f"{ISSUE_ENTITY_REPLACED}_"):
        return EntityReplacedRepairFlow(
            entry,
            str((data or {}).get("old")),
            str((data or {}).get("new")),
            (data or {}).get("meter") == "yes",
        )
    if issue_id_.startswith(f"{ISSUE_ENTITY_RENAMED}_"):
        return EntityRenamedRepairFlow(
            entry,
            str((data or {}).get("entity_id")),
            str((data or {}).get("history")),
            (data or {}).get("merge") == "yes",
            str((data or {}).get("refusal") or ""),
        )
    return TagQuotaRepairFlow(entry)
