"""The sign that this Home Assistant is there, while it has nothing to send.

Home Assistant says nothing of a state that stays, and what does not change is
not sent. A production line that stands still sends nothing at all, and to Tag
Historian that looks the same as a Home Assistant that has lost its power or its
network: after some minutes it no longer knows whether the machines stand, and
says so.

So when nothing has gone out for a minute, this Home Assistant says that it is
there (``POST /api/sources/alive``). That is no reading. It has no tag and no
value, nothing is stored of it, and it costs nothing of the day's allowance.

WHAT IT SAYS has to be true when it goes: that everything there was to send has
been sent and answered for, and that every tag so still has the value it was
last given - or, where a line goes by it and its device is gone, that it has been
marked as lost (loss.py). In the minutes before that is done it is said all the
same: the mark has the time the device was lost.

It is not said while a reading waits or is on its way, while a gap is read back
or Tag Historian has yet to say what it has of what is in doubt, nor while it has
asked to be left alone (:meth:`StateForwarder.waiting_since`,
:attr:`StateForwarder.wire_free`). Nor while the tag of an entity a line goes by
stands at another state than that one is in: its last reading was not taken
(stands.py). Nor before Home Assistant has started: until then nothing it is
connected to is there.

WHAT IT IS ANSWERED: how long nothing is to have gone out before it is said
again, and, where the account has a production line, which tags that line goes
by. Where it has none nothing comes of it, and it is asked again after a while.

A house that always talks would never have a reason to say it, and so never be
told that a line has been made, or that one goes by another signal now. It is
said every ASK_SECONDS all the same, right after a batch: what came while that
one was on its way does not hold it up, and it is said for the moment before.
But not so soon after the start that nobody here knew yet, at that moment, what
had come back with it (loss.py).

And it is said as soon as everything is sent when Tag Historian has not heard of
this Home Assistant for a while. What has changed meanwhile has come then. What
has not is in no reading, and Tag Historian cannot tell that from what is still
to come.

NOBODY IS TOLD WHEN IT DOES NOT GET THROUGH. No card, no new key asked for,
nothing said afterwards for the time that has passed: a Home Assistant without a
network is silent, as it should be. The next one goes at its time - and where
Tag Historian does not know of it (a 404) after twice as long each time, up to a
day: a gateway that has nothing behind it for a minute answers the same.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import CALLBACK_TYPE, HassJob, HomeAssistant, callback
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.start import async_at_started
from homeassistant.util import dt as dt_util

from .api import AliveAnswer
from .const import LOGGER
from .forwarder import StateForwarder
from .loss import SETTLE_SECONDS

# How long nothing has gone out for before it is said, until Tag Historian has
# answered how long that is to be - and what is made of an answer that cannot
# be meant.
EVERY_SECONDS = 60
EVERY_LEAST_SECONDS = 10
EVERY_MOST_SECONDS = 24 * 60 * 60
# How often it is said at the least, whatever is sent: a new line, and a signal
# a line goes by from now on, are known here within this time.
ASK_SECONDS = 15 * 60
# Nothing has been taken or answered for more than so many times as long as it
# is to be said again after: it was away. A quiet house is heard after each.
AWAY_TIMES = 2
# How long a Tag Historian that does not know of it is not asked again, at the
# most: a minute after the first 404, then twice as long each time.
NOT_KNOWN_SECONDS = 24 * 60 * 60
# How soon it is looked at again when it is time for it and something waits.
LOOK_SECONDS = 10
# What came while the last batch was on its way: no older than this.
FRESH_SECONDS = 10


class SignOfLife:
    """Says that this Home Assistant is there while there is nothing else to say.

    One per config entry, beside its forwarder, which has the wire.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        forwarder: StateForwarder,
        selected: list[str],
    ) -> None:
        self.hass = hass
        self.entry = entry
        self._forwarder = forwarder
        self._selected = selected
        self._stats = forwarder.stats
        self._every: float = EVERY_SECONDS
        # When Tag Historian last took a reading, when it was last told this,
        # whatever came of it, and before when it is not to be told again.
        self._heard_at = float("-inf")
        self._said_at = float("-inf")
        self._not_before = float("-inf")
        # When it was last answered, and whether nothing had been taken for a
        # while when something was, and it has not been answered since.
        self._answered_at = float("-inf")
        self._was_away = False
        # The clock when it was last looked at.
        self._looked_at = float("-inf")
        # Why Tag Historian makes nothing of it, as it last answered.
        self._because = ""
        # How long it is left alone after a 404: longer after each in a row.
        self._not_known: float = EVERY_SECONDS
        self._unsub_timer: CALLBACK_TYPE | None = None
        # Since when it is said: from when Home Assistant had started. None until then.
        self._begins_at: float | None = None
        self._stopped = False

    @callback
    def async_start(self) -> Callable[[], None]:
        """Begin, once Home Assistant has started. Returns what ends it."""
        unsub_started: CALLBACK_TYPE | None = None

        @callback
        def _stop() -> None:
            self._stopped = True
            self._forwarder.on_delivery = None
            if unsub_started is not None:
                unsub_started()
            if self._unsub_timer is not None:
                self._unsub_timer()
                self._unsub_timer = None

        if not self._selected:
            self._stats.no_sign_of_life = "no entity is selected"
            return _stop
        self._stats.no_sign_of_life = "Home Assistant has not started yet"
        self._forwarder.on_delivery = self._on_delivery
        unsub_started = async_at_started(self.hass, self._on_started)
        return _stop

    # ------------------------------------------------------------------
    # When
    # ------------------------------------------------------------------

    @callback
    def _on_started(self, _hass: HomeAssistant) -> None:
        self._begins_at = self._now()
        self._look()

    @callback
    def _on_look(self, _now: object) -> None:
        self._unsub_timer = None
        self._look()

    @callback
    def _on_delivery(self) -> None:
        """Tag Historian has just taken a batch: the house talks, and is heard."""
        now = self._now()
        if now - max(self._heard_at, self._answered_at) > AWAY_TIMES * self._every:
            self._was_away = True
        self._heard_at = now
        if self._begins_at is not None:
            self._stats.no_sign_of_life = self._because
            self._look(after_a_batch=True)

    @callback
    def _look(self, *, after_a_batch: bool = False) -> None:
        """Say it, if it is time for it and nothing is in its way."""
        now = self._now()
        if self._stopped or self._begins_at is None:
            return
        if (left := self._due() - now) > 0:
            self._look_in(left)
            return
        self._forwarder.loss.look()  # what is lost is marked first
        waiting = self._forwarder.waiting_since()
        # As it was before the first of those that wait, if any do.
        said_for = now if waiting is None else min(now, int(waiting) - 1)
        if waiting is not None and not (
            after_a_batch
            and now - waiting <= FRESH_SECONDS
            and said_for >= self._begins_at + SETTLE_SECONDS
            and said_for >= self._forwarder.loss.stands.known_since
        ):
            why = "readings are waiting to be sent"
        elif not self._forwarder.wire_free:
            why = "the forwarder is not done with what came before"
        elif unsaid := self._forwarder.loss.stands.unsaid:
            why = f"Tag Historian does not have the present state of {', '.join(unsaid)}"
        else:
            self._said_at = now
            self.entry.async_create_background_task(
                self.hass,
                self._async_say(datetime.fromtimestamp(said_for, UTC)),
                "tag_historian_sign_of_life",
            )
            return
        self._stats.no_sign_of_life = why
        self._look_in(LOOK_SECONDS)

    @callback
    def _look_in(self, seconds: float) -> None:
        if self._stopped or self._unsub_timer is not None:
            return
        self._unsub_timer = async_call_later(
            self.hass,
            min(seconds, ASK_SECONDS),
            HassJob(self._on_look, "tag_historian_sign_of_life", cancel_on_shutdown=True),
        )

    def _now(self) -> float:
        """The clock. When it has been put back, what was noted by it goes back with it."""
        now = dt_util.utcnow().timestamp()
        if (back := self._looked_at - now) > 0:
            self._heard_at -= back
            self._answered_at -= back
            self._said_at -= back
            self._not_before -= back
            if self._begins_at is not None:
                self._begins_at -= back
        self._looked_at = now
        return now

    def _due(self) -> float:
        """When it is to be said next, if nothing goes out until then."""
        when_quiet = max(self._heard_at, self._said_at) + self._every
        when_not = self._said_at + (
            self._every if self._was_away else max(self._every, ASK_SECONDS)
        )
        return max(self._not_before, min(when_quiet, when_not))

    # ------------------------------------------------------------------
    # Saying it
    # ------------------------------------------------------------------

    async def _async_say(self, at: datetime) -> None:
        try:
            self._answered(await self._forwarder.async_say_alive(at))
        except Exception as err:  # whatever it is, nothing is lost and nobody is told
            LOGGER.debug("Tag Historian was not told that Home Assistant is there: %s", err)
            self._stats.no_sign_of_life = str(err) or type(err).__name__
            wait = min(getattr(err, "retry_after", 0), NOT_KNOWN_SECONDS)
            self._not_before = self._now() + wait
        finally:
            self._look_in(max(0.0, self._due() - self._now()))

    @callback
    def _answered(self, answer: AliveAnswer | None) -> None:
        self._answered_at = self._now()
        self._was_away = False
        if answer is None:
            self._not_before = self._now() + self._not_known
            self._not_known = min(2 * self._not_known, NOT_KNOWN_SECONDS)
            self._because = "this Tag Historian does not take it"
            self._forwarder.loss.want(frozenset())
        else:
            self._not_known = EVERY_SECONDS
            self._every = min(max(answer.every_seconds, EVERY_LEAST_SECONDS), EVERY_MOST_SECONDS)
            self._forwarder.loss.want(answer.tell_if_lost or frozenset())
            if answer.tell_if_lost is None:
                self._because = "the account has no production line"
            else:
                self._because = ""
                self._stats.signs_of_life += 1
        self._stats.no_sign_of_life = self._because
