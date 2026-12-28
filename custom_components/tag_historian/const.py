"""Constants for the Tag Historian integration.

Deliberately absent from this file: tag limits, reading limits, plan names and
prices. Every one of those is read from the API at runtime
(``GET /api/usage/limits``), because a number typed here is a number that goes
stale the day pricing changes and then lies to the user from inside their own
Home Assistant. tests/test_no_hardcoded_quotas.py enforces that.
"""

from __future__ import annotations

import logging
from typing import Final

DOMAIN: Final = "tag_historian"
LOGGER: Final = logging.getLogger(__package__)

# Config entry data (secret / connection identity - survives an options change).
CONF_HOST: Final = "host"
CONF_API_KEY: Final = "api_key"

# Config entry options (the selection - changed freely from the options flow).
CONF_ENTITIES: Final = "entities"
CONF_MIN_INTERVAL: Final = "min_interval"

# Whether power sensors are sent more often than the minimum interval: an
# entity whose device class is power and whose unit is W or kW gets
# FAST_POWER_INTERVAL_SECONDS between its readings instead (when that is
# shorter). OFF by default, because it spends more of the daily reading
# allowance - the review screen shows how much, with the account's own
# numbers - and it never takes effect where its worst case would be above the
# plan's daily allowance: not on the review screen, and not later at runtime
# (fast_power.py). It is for Tag Historian's Loads, which finds an appliance by the
# step it makes in the house's total power, and tells two appliances of
# nearly the same size apart far better from a reading every two seconds than
# from one every ten.
CONF_FAST_POWER: Final = "fast_power"

# Whether renaming an entity in Home Assistant renames its tag in Tag Historian
# too, so the history goes on under the new name (renames.py). Off by default:
# the user is asked through a repair card instead.
CONF_FOLLOW_RENAMES: Final = "follow_renames"

# {entity_id: entity_id} - readings of the first are sent under the tag of the
# second. Only ever set for an entity renamed in Home Assistant whose tag has
# not been renamed yet, so its readings go on landing in the history they
# belong to, at no extra tag, until the rename is confirmed (renames.py).
CONF_SEND_AS: Final = "send_as"

# {entity_id: ISO timestamp} - a renamed entity whose readings went into a tag
# of its own from that moment, its history left in the old tag: "Start a new
# tag" or "Keep them apart" on the rename card (renames.py). The history import
# leaves such an entity alone (importer.py). Kept when the selection changes:
# deselecting the entity and selecting it again does not make the old tag's
# history its own.
CONF_OWN_TAG_SINCE: Final = "own_tag_since"

# Whether Tag Historian may be told this Home Assistant's approximate location,
# so the account can show the outdoor weather from SMHI's nearest stations
# beside its charts (place.py). OFF by default: a location is the user's to
# give, and they tick it. Rounded to a tenth of a degree - about 10 km - here,
# before it leaves Home Assistant, and again by the API.
CONF_SHARE_LOCATION: Final = "share_approximate_location"

# Whether the first setup of the entry brings the history Home Assistant
# already has - its long-term statistics first, then the recorder's readings
# (importer.py). Asked on the last screen of a new entry, ticked by default.
# An entry made before that screen existed has no such option at all, and is
# offered the same through a repair card instead (repairs.py). Its label
# (import_on_setup in translations/, one file per language) is quoted by the
# README, by taghistorian.com's home page and docs/home-assistant-hacs, and by
# the Overview in Tag Historian, in English and by its English wording; change
# them with it.
CONF_IMPORT_ON_SETUP: Final = "import_on_setup"

DEFAULT_HOST: Final = "api.taghistorian.com"

# Where somebody who has no account yet signs up, offered on the Connect screen
# (config.step.user, placeholder signup_url): the sign-up form on
# taghistorian.com, ?from=hacs so a sign-up can say it began here. It is a
# placeholder rather than part of the sentence because hassfest refuses a URL
# in a translation string ("please use description placeholders instead").
# The website has its home page, and so its form, in these languages besides
# English; the form creates the account in the language of the page it is on.
SIGNUP_URL: Final = "https://taghistorian.com/?from=hacs#signup"
SIGNUP_LANGUAGES: Final = ("sv", "de", "es", "fr", "pt")

# The three write-path limits below are PROTOCOL facts, not plan facts, so they
# are safe to hold as constants. Each mirrors a named constant on the API side.

# InfluxWriteController.MaxPointsPerRequest is 5,000, and it counts FIELDS as well
# as lines. A reading of ours has up to five: the value, the friendly name, the
# unit, the state class and the last reset. Above it the endpoint answers 413,
# and stores nothing of the request. An ordinary flush is far from it; what an
# outage has held is not.
MAX_POINTS_PER_REQUEST: Final = 1000

# Matched to the built-in influxdb integration's BATCH_BUFFER_SIZE/BATCH_TIMEOUT.
# Two triggers, whichever comes first: a full buffer, or a quiet second. The
# second one is what stops a house with one slow sensor from holding a reading
# hostage until 99 more arrive.
BATCH_BUFFER_SIZE: Final = 100
BATCH_TIMEOUT_SECONDS: Final = 1.0

# Bounded, and bounded on purpose. A queue that grows without limit during an
# outage turns a 20-minute API blip into an out-of-memory kill of the whole
# Home Assistant process. When it overflows the OLDEST readings go first and a
# counter moves - and the backfill reads them back from the recorder once Tag
# Historian answers again (see forwarder.py). The same bound holds for what is
# saved to .storage when Home Assistant stops, so that file stays under a few
# megabytes however long the outage was.
MAX_QUEUE_LENGTH: Final = 10000

# How many recorded readings one backfill request carries, and how many the
# backfill holds read-ahead of the wire. Recorder reads are local and quick;
# the cap keeps a day-long gap from being one enormous list in memory.
BACKFILL_BATCH_SIZE: Final = 1000

# The recorder is read in windows of this many hours, per entity, for both
# the backfill and the history import: a chatty sensor writes tens of
# thousands of states a day, and one query for a whole fortnight of it would
# be a fortnight of State objects in memory at once.
RECORDER_WINDOW_HOURS: Final = 24

# How long the first catch-up after a start waits, at a time, for the recorder
# to write what it has been handed (history.async_written). It writes nothing
# until Home Assistant has started; live readings wait in the buffer meanwhile.
RECORDER_WAIT_SECONDS: Final = 60

# How often, at most, the forwarder saves how far Tag Historian has
# acknowledged each entity while writes go through - seldom, for the SD card.
# It bounds the stretch that is in doubt after a crash when Tag Historian
# cannot say what it has (forwarder.py) - and sooner when something seldom was
# lost, so that the count of it survives a restart. Not for a refusal, which can
# go on for as long as nobody does anything about it.
WATERMARK_SAVE_SECONDS: Final = 300
LOSS_SAVE_SECONDS: Final = 30

# Readings per history-import request. Below the endpoint's own per-batch
# ceiling (ImportService.MaxReadingsPerBatch, 5 000) so one request stays well
# inside IMPORT_TIMEOUT_SECONDS: the endpoint checks every reading against the
# day files it would land in before it stores anything.
IMPORT_BATCH_SIZE: Final = 2000

# An import batch does more work per request than a live write (the
# duplicate check reads day files), so it gets longer than a write's
# HTTP_TIMEOUT_SECONDS before it is given up on and retried.
IMPORT_TIMEOUT_SECONDS: Final = 30

# How long the import waits after a socket error before it tries the same
# batch again, and how many failed sends of one batch it allows before it
# stops - stopped, not finished: running the action again carries on where it
# left off. A 429/503 between two failures is a wait, not a failure, and does
# not start the count again. taghistorian.com/docs/home-assistant-hacs quotes
# the ten sends, as the README does; change both with it. The failed stop's
# notification reads it.
IMPORT_RETRY_SECONDS: Final = 30
IMPORT_MAX_CONNECTION_FAILURES: Final = 10

# How long, in waits added up, one batch is sent again while Tag Historian
# answers 429 or 503, and the longest wait between two sends. Its own waits
# are short - 15 seconds for a file that did not read, minutes for a month not
# ready yet, the deploy's grace at most half an hour - so a batch still not
# taken after two hours is not "a moment": the import stops as unreachable and
# carries on at the next start, rather than asking every 15 seconds for good
# (each ask one more request for Tag Historian to answer). Between sends the
# wait doubles, with the answer's Retry-After as its floor. The hours
# endpoint's turns ("busy", "account_busy") are the exception for their first
# IMPORT_MAX_TURN_RETRIES resends: those are sent at exactly Retry-After, and
# only then does the wait double, within the same two hours
# (importer._TURN_REASONS says why each is resent that way).
# taghistorian.com/docs/home-assistant-hacs quotes the two hours, as the
# README does; change both with it.
IMPORT_MAX_RETRY_SECONDS: Final = 2 * 60 * 60
IMPORT_MAX_RETRY_WAIT_SECONDS: Final = 15 * 60

# How many times one hours batch refused for its turn ("busy", "account_busy")
# is sent again at exactly its Retry-After before it waits like any other 503.
# The API keeps the hours turn ("busy") free for a refused batch until its
# retry is due and renews that at every refusal, so beside one other import
# past its first batches (which go ahead of every other account by design) the
# batch is either in line (2 s) or kept for (Retry-After, 3 s), and gets in
# when the batch ahead of it ends. Six resends, five seconds apart,
# cover a batch ahead of it for as long as its own client waits for it
# (IMPORT_TIMEOUT_SECONDS); three covered some fifteen seconds, and a batch
# ahead of it taking longer left this one doubling past the turn kept for it,
# minutes per batch. One still refused after six is behind a stalled turn or a
# queue of several accounts, where a send every three seconds for two hours of
# waits would be some 2 400 sends; with the doubling after six it is some 22.
IMPORT_MAX_TURN_RETRIES: Final = 6

# How many loads in a row carry a paused import on by themselves without it
# getting any further (importer.HistoryImporter.async_load). A Tag Historian
# that is down comes back; a batch that fails the same way every time does
# not, and carried on at every start it would be sent for good.
# taghistorian.com/docs/home-assistant-hacs quotes the three starts, as the
# README does; change both with it.
IMPORT_MAX_RESUMES_ON_LOAD: Final = 3

# Hours per request of the statistics phase. ImportService.MaxHoursPerBatch
# on the API side; above it the hours endpoint answers 413. A batch is whole
# UTC months of one entity, so it holds at most six of them.
MAX_HOURS_PER_REQUEST: Final = 5000

# Services. Stable strings: automations call them by name.
SERVICE_IMPORT_HISTORY: Final = "import_history"
ATTR_CONFIG_ENTRY_ID: Final = "config_entry_id"
ATTR_DAYS: Final = "days"
# Whether the import brings Home Assistant's long-term statistics too, before
# the recorder's readings. On unless said otherwise.
ATTR_STATISTICS: Final = "statistics"

# The furthest back an import may be asked to reach, in days: the ten years
# Tag Historian keeps hourly history for. The statistics phase goes no
# further back than the API's own oldestAllowed either way.
MAX_IMPORT_DAYS: Final = 3650

# .storage keys, one of each per config entry. Version bumps here need a
# migration; the key names must not change, or a restart forgets what it was
# holding.
STORAGE_VERSION: Final = 1
STORAGE_KEY_FORWARDER: Final = "tag_historian.{entry_id}.forwarder"
STORAGE_KEY_IMPORT: Final = "tag_historian.{entry_id}.import"
# The finished runs of the last answer, and which were fired (runs.py).
STORAGE_KEY_RUNS: Final = "tag_historian.{entry_id}.runs"

# Dispatcher signal the import sensor listens on.
SIGNAL_IMPORT_UPDATED: Final = "tag_historian_import_updated_{entry_id}"

# Default minimum seconds between two readings of the SAME entity.
#
# Not a plan number: every tier divides to the same ratio (each tier's daily
# reading allowance divided by its tag allowance is 10 000 readings per tag per
# day, i.e. one every 8.64 s), so 10 s is the rounded-up floor that fits any
# plan at full tag count. The figure the config flow actually SHOWS the user is
# computed from their own MeasurementsPerDayLimit and their own selection size,
# not from this constant.
DEFAULT_MIN_INTERVAL_SECONDS: Final = 10

# Seconds between two readings of the same POWER sensor when the user has
# ticked CONF_FAST_POWER. A mechanic, not a plan number: a Tibber Pulse and
# most P1 readers report every one to two seconds, so two seconds keeps
# nearly every reading they make, and the cost is shown before it is taken
# (fast_power.readings_per_day). Never longer than the minimum interval: a
# user who set that below two seconds keeps it for power sensors too.
FAST_POWER_INTERVAL_SECONDS: Final = 2

# Quota is a billing surface, not a live metric. Fifteen minutes is often
# enough to catch "you are at your limit" long before the user goes looking.
QUOTA_UPDATE_INTERVAL_MINUTES: Final = 15

# Until the first answer after a start, the quota is asked for this often: the
# forwarder buffers meanwhile, and starts sending with it.
QUOTA_FIRST_ANSWER_SECONDS: Final = 60

HTTP_TIMEOUT_SECONDS: Final = 10

# How long a setup, reauthentication or Configure screen waits for Tag
# Historian's answer once connected. When the API cannot check a key just now
# it may take up to about half a minute to say so (a 503 with reason
# sign_in_unavailable), and a screen that gave up sooner would wrongly say to
# check the address. Connecting still gets HTTP_TIMEOUT_SECONDS, so an address
# that does not answer is still said as one within that. Only the screens, and
# starting an import, which a person always asks for (api.async_start_import):
# the forwarder's bounds are built on HTTP_TIMEOUT_SECONDS for a write.
DIALOG_TIMEOUT_SECONDS: Final = 45

# Repair issue ids. Stable strings - changing one orphans an issue that is
# already showing in somebody's repairs panel.
ISSUE_TAG_QUOTA: Final = "tag_quota_exceeded"
ISSUE_DAILY_QUOTA: Final = "daily_quota_exceeded"
ISSUE_WRITE_FORBIDDEN: Final = "write_forbidden"
ISSUE_SERVICE_UNAVAILABLE: Final = "service_unavailable"
ISSUE_NOT_REACHED: Final = "not_reached"
ISSUE_ENTITY_RENAMED: Final = "entity_renamed"
ISSUE_BRING_YEARS: Final = "bring_years"
# "Send power sensors more often" is ticked, and no longer fits the plan's daily
# readings allowance, so the power sensors are held at the minimum interval
# (fast_power.py).
ISSUE_FAST_POWER: Final = "fast_power_does_not_fit"

# How long to wait before asking Tag Historian again to rename a tag after it
# could not be reached or could not take the request. A rename that waits
# costs nothing - the readings go on being stored under the old name
# meanwhile - so this is unhurried.
RENAME_RETRY_SECONDS: Final = 900

# A single 503 is our problem and none of the user's business. Only after the
# writes have been failing this long does it become something they should see.
SERVICE_UNAVAILABLE_ISSUE_AFTER_SECONDS: Final = 1800

PRICING_URL: Final = "https://taghistorian.com/pricing"
# This integration's own guide: the same page as "documentation" in
# manifest.json, which is the link Home Assistant shows. /docs/home-assistant
# is the guide to the built-in influxdb integration instead.
# tests/test_user_facing_text.py holds the two together.
DOCS_URL: Final = "https://taghistorian.com/docs/home-assistant-hacs"

# A device replaced in Home Assistant (replacements.py): the card that offers
# to keep the old entity's history under the new one. Its id, like the others
# above, is a stable string.
ISSUE_ENTITY_REPLACED: Final = "entity_replaced"
STORAGE_KEY_REPLACEMENTS: Final = "tag_historian.{entry_id}.replacements"
# The guide the card links: rename, merge and "Meter replaced at..." in Tag
# Historian, and what none of them changes in Home Assistant.
REPLACE_DEVICE_URL: Final = "https://taghistorian.com/docs/replace-device"

# How long after an entry is set up the first look for replaced devices is
# taken, and how often from then on. Unhurried: the offer is about years of
# history, and what the new device measures while it waits is read back from
# the recorder when it is answered - as far back as the recorder keeps it.
REPLACEMENT_FIRST_SCAN_SECONDS: Final = 300
REPLACEMENT_SCAN_MINUTES: Final = 15

# How long the card's "Yes" waits for its entry to be running: a reload under
# way - an option changed, an entity renamed - is over in seconds. An entry
# that is disabled, or waits for a new key, is not waited for at all.
REPLACEMENT_ENTRY_WAIT_SECONDS: Final = 30

# How long an entity has to have been unavailable before another may be taken
# for its successor. A plug pulled for the evening, a hub restarting and a
# battery being changed are all shorter. An entity REMOVED from Home Assistant
# does not wait: removing it was somebody's decision already.
REPLACEMENT_UNAVAILABLE_HOURS: Final = 6

# The longest an old entity and a new one may both have been there for the
# new one to be taken for its successor: time enough to fit the new device
# before the old one is taken down. Two sensors side by side for longer are
# two sensors.
REPLACEMENT_MAX_OVERLAP_HOURS: Final = 24
