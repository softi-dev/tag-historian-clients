# Tag Historian for Home Assistant

Home Assistant's recorder keeps about ten days of readings unless you tell it
otherwise. This integration sends the sensors you pick to
[Tag Historian](https://taghistorian.com), a hosted time-series database, which
keeps them:

- **Ten years of hourly history, on every plan.** Every reading for as long as
  your plan keeps full resolution, then the hourly minimum, maximum, average and
  count for ten years - see
  [how long data is kept](https://taghistorian.com/docs/retention).
- **The years Home Assistant already has come along.** Setup brings its
  long-term statistics and the recorder's last days into Tag Historian, outside
  your daily reading allowance. See [Import your history](#import-your-history).
- **Replace a device and keep its history.** Give the new entity the old one's
  id and the old series carries on. If the new device had already started a
  series of its own, the two are merged into one history under the old name -
  you choose on a Repairs card, or let the integration do it - and the
  merged-in series stops counting against your plan. A merge can be undone in Tag Historian Explorer. See
  [When you rename an entity](#when-you-rename-an-entity). With new ids instead,
  a Repairs card offers to keep the old device's years under the new entity:
  see [When you replace a device](#when-you-replace-a-device).
- **On/off history too.** Lights, switches, fans, automations, helpers and
  binary sensors (on/off) and covers (open/closed) are stored as 1 and 0, so a
  chart shows when the heat pump ran. See [What one entity costs](#what-one-entity-costs).
- **No YAML.** You pick the entities in a normal Home Assistant dialog, which
  shows how many series your plan allows, how many you have left, and what your
  selection will cost against your daily reading allowance - read live from
  your own account. Changing the selection later needs no restart.

**[Try the demo](https://app.taghistorian.com/demo)** - no account needed -
or **[create a free account](https://taghistorian.com/?from=hacs#signup)**, then
[install](#install) and [set up](#set-up) the integration.

The Python client, the MCP server for AI assistants, the InfluxDB copy tool,
the Grafana dashboard, the Node-RED flow and the collector live in this
repository too - see [Also in this repository](#also-in-this-repository).

## Running InfluxDB for Home Assistant? Keep it, or drop the server

If Home Assistant writes to an InfluxDB of your own and you are happy running
it, keep it: a local database costs only the machine it is on, and nothing here
asks you to move. Move when you would rather not run a database for this at
all — then Tag Historian is the database, somebody else runs it, and the
history you already have comes along.

**What stays the same.** Each entity keeps its name —
`sensor.outdoor_temperature` is the tag `sensor.outdoor_temperature`, in the
copied history and live alike — and Grafana can still draw it, through Grafana
Labs' Infinity data source and the dashboard in step 3 rather than your old
InfluxDB queries. The live sending moves to this integration, with a picker in
place of your `include` filter. Without it, Home Assistant's own InfluxDB
integration can keep doing it: Tag Historian speaks the InfluxDB v2 write API,
so that switch is the integration's own dialog, and the filter stays as it is.

**What you gain.** No database to run, upgrade or back up. Full resolution for
as long as your plan keeps it, then hourly minimum, maximum, average and count
for ten years, on every plan — see
[how long data is kept](https://taghistorian.com/docs/retention). A nightly
backup to a geo-redundant vault whose offsite copy sits in a second Swedish
region. Alerts by email, push and chat when a value crosses a limit or a sensor
goes quiet.

**What you give up.** InfluxQL and Flux: data comes back out through Tag
Historian's own API, its charts, exports and Grafana's Infinity data source, not
through InfluxDB tooling. Text states and attributes are not stored, only
numbers. And it is a paid service past the free plan's tags.

**The move, in three steps** (in full, with the order that matters, at
[taghistorian.com/docs/migrate-from-influxdb](https://taghistorian.com/docs/migrate-from-influxdb)):

1. **Copy the history** with [`influxdb-migration/`](influxdb-migration/) while
   Home Assistant still writes to InfluxDB. It names every tag exactly as live
   forwarding will, carries each entity's friendly name and unit, and spreads a
   big history over as many days as your plan's daily allowance needs — with a
   dry run first and a resume file throughout.
2. **Switch the live data to Tag Historian** straight after the copy's last
   catch-up run, one of two ways — and only one of them, because both would
   send every reading twice:
   - **This integration**, if you can install it: [install](#install) and
     [set it up](#set-up), pick the entities the copy took, then delete the
     InfluxDB entry, or leave it writing to your own InfluxDB if you are keeping
     that too. It names a tag after the entity id, as the copy does — unless
     your InfluxDB configuration adds tags of its own, from a `tags:` block for
     instance: the copy puts those in the tag names, as the built-in integration
     does, and this integration does not, so take the second way then.
   - **Home Assistant's built-in InfluxDB integration**, pointed at Tag
     Historian: **Reconfigure** on an InfluxDB 2.x connection; for 1.x, which
     Reconfigure cannot turn into 2.x, delete the entry and add it again as
     v2.x. [taghistorian.com/docs/home-assistant](https://taghistorian.com/docs/home-assistant)
     has both.
3. **Import [`grafana/home-assistant.json`](grafana/)** into Grafana: an entity
   dropdown and a chart per entity, in its tag's unit and under its friendly
   name. The copy gives every entity it copies its unit, and this integration
   sends the unit of every entity that has one. With the built-in integration,
   set the unit of an entity you add to Home Assistant later once on the tag's
   page in Tag Historian Explorer, because on its default settings it does not
   send it in a form Tag Historian reads.

Every limit that decides how long step 1 takes — tags, readings a day — is read
from your own account when the copy runs, and the dry run prints them.

With this integration doing step 2, its [history import](#import-your-history)
adds to the copy and never doubles it: Tag Historian counts the copied readings
as live data, and an import only takes what is older than a series' first live
reading, under any name the series has had — an entity renamed after the copy
included. It brings what the recorder has from before your InfluxDB did, if
anything, and the history of entities your InfluxDB never had.

## This one, or the built-in integration?

This one, if you can install it - from the Marketplace, or HACS before Home
Assistant 2026.11: it is the way Tag Historian recommends
sending Home Assistant history, on
[taghistorian.com](https://taghistorian.com/docs/home-assistant-hacs) and on the
Explorer's first screen. Otherwise, Home Assistant's **built-in `influxdb`
integration works** with Tag Historian
too — its setup is at
[taghistorian.com/docs/home-assistant](https://taghistorian.com/docs/home-assistant) —
and if you already run it and are happy with it, nothing forces a move.

What this integration has that the built-in one does not:

- **No YAML, no restart.** Entity selection is a picker, and changing it later
  is a picker again.
- **The picker is a short list.** A normal Home Assistant has several hundred
  entities and almost none of them are worth a series. What you get is the
  things whose *job* is to report something — sensors, binary sensors, numbers,
  counters — with the best ones already ticked. The list is decided by what
  each entity is, not by what it happens to read at that moment, so a flat
  battery never removes anything from it. Everything else is one toggle away,
  not gone.
- **The quota is visible while you choose.** Tag Historian charges by the
  number of series, not by how much data they hold, so *which* entities you
  send is the decision that matters. This shows you the budget as you spend it,
  and refuses to let you sail past it without saying so.
- **History that survives a rename.** Rename an entity in Home Assistant, or
  replace a meter and give the new one the old one's id, and the series follows
  it with its history intact - nothing is lost, nothing starts over, and it does
  not cost a second series. See [When you rename an entity](#when-you-rename-an-entity).
- **It can tell you why data stopped arriving.** The built-in integration
  cannot: it has one failure mode, it never reads the `Retry-After` header, and
  it has no notion of the API's "some of that batch was refused" answer. This
  one turns each of those into a Repairs card that says which problem it is and
  what to do — a revoked key, entities beyond your plan's series count, the
  daily reading allowance being spent, or Tag Historian simply being busy. The
  last two are different problems and are never described as the same one.
- **It brings the history you already have — the years of it.** Home
  Assistant's long-term statistics hold an hourly summary of every sensor with
  a state class for as long as its database lives, often years; the recorder
  holds every reading of the last days. Setup brings both into Tag Historian,
  the years first — off an SD card, more often than not, the part of a Home
  Assistant box most likely to fail — and neither counts against your daily
  reading allowance. See [Import your history](#import-your-history).
- **A restart or an outage does not cost you your readings.** Readings it
  could not deliver are saved when Home Assistant stops and sent when it
  starts again, and readings it had to let go of during an outage, or was not
  there for, are read back from the recorder while the recorder still has
  them. See [When the
  connection or Home Assistant goes
  away](#when-the-connection-or-home-assistant-goes-away).

What it does **not** do: bring readings back from Tag Historian into Home
Assistant, replace the recorder, or keep attributes as history. What comes back
is [when a run finished](#tell-me-when-the-washing-machine-is-done) and [whether
an hour was unusual](#tell-me-when-the-freezer-is-unusually-warm), from version
2026.17.0. Your entities' states are exported one way - each with the entity's
friendly name and unit, so the series is called what Home Assistant calls it and
its readings carry their unit, and with its state class, so a meter is a meter
in Tag Historian too.

## Install

### From the Marketplace

[![Open your Home Assistant instance and open the Tag Historian repository in the Marketplace.](https://my.home-assistant.io/badges/marketplace_repository.svg)](https://my.home-assistant.io/redirect/marketplace_repository/?owner=softi-dev&repository=tag-historian-clients&category=integration)

Since Home Assistant 2026.11, HACS is built in as the Marketplace. Open
**Settings → Marketplace**, search for **Tag Historian**, press **Install**,
and **Install** again in the dialog. Home Assistant then opens the setup by
itself, or asks for a restart first.

On an older Home Assistant the same store is HACS, where Tag Historian is in
the default list: search for **Tag Historian**, press **Download**, and restart
Home Assistant.

The button above is the shortcut: it opens the integration in the Marketplace
(or HACS) on your own Home Assistant, through My Home Assistant, which asks for
your Home Assistant's address the first time. It installs nothing by itself.

### By hand

Copy `custom_components/tag_historian/` into your Home Assistant
`config/custom_components/` directory and restart.

## Set up

**Settings → Devices & services → Add integration → Tag Historian**, or, once
it is installed and Home Assistant has restarted:

[![Open your Home Assistant instance and start setting up the Tag Historian integration.](https://my.home-assistant.io/badges/config_flow_start.svg)](https://my.home-assistant.io/redirect/config_flow_start/?domain=tag_historian)

You will need an API key whose **Scope** is **Write**, created in the Tag
Historian dashboard under API keys: press **Create New Key**, name it, and leave
**Scope** on **Write**, where the dialog opens. A Read key is refused the moment
this integration tries to forward anything; it is detected during setup and
named as such, rather than failing quietly later. The key list shows the scope
beside every key, so you can check one you already have instead of issuing
another.

A Write key forwards readings, and creates a tag the first time it writes to a
name that does not exist yet — against your tag allowance. It cannot issue or
revoke API keys, not even its own; it cannot delete a tag, which is what deletes
that tag's history; it cannot change your plan or cancel your subscription; and
it cannot invite or remove anyone from your team. Those endpoints refuse it with
a `403`; they do not quietly do nothing. It can rename a tag or merge one into
another, which is how this integration carries a renamed entity's history
over. Neither deletes anything: the history stays where it is stored, and both
can be undone in Tag Historian Explorer. The key an account recovery hands you
is **Admin**, which is the whole account, and Home Assistant has no use for any
of it.

Four screens:

1. **Connect.** Host (leave the default alone unless you self-host) and your
   API key. The key is checked against your account before anything is saved,
   so a typo is caught here rather than a week later.
2. **Choose.** The entities whose job is to report something, with the best
   candidates already ticked and spread across your devices, cut off at the
   number of series your plan has left. Things you *operate* rather than
   measure — lights, switches, locks, automations, scripts, update entities,
   the sun — are not in the list until you tick **Show every entity**, which
   puts every entity in the install back in it, unfiltered. There is also a
   minimum interval, which is how you stop a chatty sensor spending your daily
   reading allowance (the newest reading it holds back is sent when the interval
   is up, so an entity never stays on a value it has left), and **Send power sensors more often**, which is off
   until you tick it ([what it does and costs](#power-sensors-more-often)).

   The same screen has **Use my approximate location (about 10 km) for
   outdoor weather from SMHI**, off until you tick it. Ticked, this Home
   Assistant's location is rounded to a tenth of a degree and proposed as your
   account's place, so Tag Historian can draw the outdoor temperature and
   precipitation from the Swedish Meteorological and Hydrological Institute's
   nearest weather stations beside your charts (Sweden only). It is only a
   proposal: a place already set in Tag Historian's Settings stays, and that is
   where you change or remove it. Left off, nothing about your location is
   sent.

   A sensor with no device class and no state class is listed but left
   unticked. Home Assistant knows nothing about those either way: most are
   hand-written template sensors reporting a number, and a few report a word
   instead — see [what one entity costs](#what-one-entity-costs) for what
   happens if you tick one of the latter.
3. **Review.** The same sums, recomputed from what you actually ticked. If
   everything fits, that is all the screen says. If your selection needs more
   series than you have, it says so instead and offers to trim it back for you
   — it removes the lowest-ranked entities that need a *new* series, and never
   one whose series already exists, because that one was costing you nothing.
4. **Bring the history Home Assistant already has**, ticked. Leave it ticked
   and, once the integration is set up, the history Home Assistant holds for
   the entities you chose goes to Tag Historian in the background: the hourly
   long-term statistics first, then the recorder's readings — see
   [Import your history](#import-your-history). Untick it to do that later,
   or never. The screen also says that this Home Assistant's **time zone** is
   proposed to your account. Your account's days, months and alert times are
   in the account's time zone, and Tag Historian takes Home Assistant's only if
   the account has none yet - none chosen in Tag Historian's Settings, none on
   the account owner's email channel under Alarms, and none proposed earlier.
   It is changed in Tag Historian, under Settings.

If your account has no free series at all and everything you picked would need
one, setup stops and says so rather than finishing with an empty selection.

**Already set up before version 2026.12.0?** The update keeps your selection,
your saved buffer and your import's progress as they were. Like a new setup,
it proposes this Home Assistant's **time zone** to your account from its first
start - taken only if the account has none yet, as above, and changed in Tag
Historian, under Settings. And it puts one card under **Settings → Repairs**:
*Bring the years Home Assistant already has into Tag Historian*. Submitting it
starts the same import the fourth screen does; it is asked once, and again if
that Tag Historian could not take the years yet.

Change any of it later: **Settings → Devices & services → Tag Historian →
Configure → Change what you keep history for.**

## Import your history

Home Assistant keeps two kinds of history, and the import brings both, in this
order:

1. **Its long-term statistics — the years.** For every sensor with a state
   class, Home Assistant keeps one row per hour for as long as its database
   lives: the hour's average, minimum and maximum, or a meter's reading and its
   use in the hour. That is usually years, from long before you installed this
   integration. They go into Tag Historian as hourly history — marked there as
   Home Assistant's statistics, because they are summaries rather than
   readings — as far back as Home Assistant has them, and at most ten years.
   Binary sensors, number and counter helpers, and sensors without a
   state_class have no long-term statistics.
2. **What the recorder holds — the readings.** Every state change of the last
   days (10 by default), with its original timestamp, through the same rules
   as the live readings: the same numbers and on/off words, `unavailable` left
   as a gap, the same minimum interval (and the last reading before a silence
   is sent here too), timestamps to the second. Where a
   reading falls in an hour the statistics brought, Tag Historian keeps the
   reading's hour.

A new installation does this by itself unless you untick **Bring the history
Home Assistant already has** on the last setup screen, and one set up before
2026.12.0 is offered it on a Repairs card (see [Set up](#set-up)). At any
time: **Settings → Devices & services → Tag Historian → Configure → Import the
history Home Assistant already has**, or the action
`tag_historian.import_history` (from **Developer tools → Actions**, a script or
an automation):

```yaml
action: tag_historian.import_history
data:
  entity_id:            # optional: default is every entity you keep history for
    - sensor.house_power
  statistics: true      # optional: false imports the recorder's readings only
  days: 3650            # optional: how far back; default is as far as each part reaches
```

It runs in the background: the **Tag Historian history import** sensor shows
how far it is (`idle`, `running`, `finished` or `stopped`, with the counts as
attributes — `hours_stored` and `hours_skipped` for the statistics), and a
notification says when it is done: which entities brought hourly history and
since when, which had none and why, and what happened to the readings. A
restart carries a running import on where it stopped. One that stopped because
Tag Historian could not be reached, or was too busy to take it for two hours,
is carried on by the next start too — for up to three starts in a row that get
it no further. After that, or after an error that could come back at every
start (one in this integration or in reading Home Assistant's recorder, or Tag
Historian answering the same batch with a server error ten times), it waits for
you: the notification says so, and running the import again stores nothing
twice.

What Tag Historian holds an import to. The readings' allowance, your plan's
full-resolution window, the tag limit and the storage cap are your own
account's, read from Tag Historian and never written into this integration;
the hourly history's terms are the same on every plan:

- **History only.** Hours and readings older than the moment the import
  started, older than the first reading of the entity Tag Historian received
  live, and older than the start of the first import of that entity (for a
  renamed series, under any name it has had). Everything after that is your
  live data, which this integration sends itself — including readings still
  waiting to be sent, so nothing arrives twice. Importing the same history
  again works; feeding an entity fresh readings through imports does not.
- **An allowance for the hourly history.** Up to ten years of hours per tag
  of your plan's tag limit, every 30 days, counted on its own: the hours do not
  count against your daily reading allowance, your import allowance or your
  storage cap. When it is used up, the statistics stop for now and say from
  which date the rest can go in; the readings go on.
- **Your import allowance for the readings, instead of the daily one.**
  Imported readings do not count against your daily reading allowance. Each
  account has an import allowance instead: your plan's daily reading allowance
  times its full-resolution window in days — what the plan could have stored
  in that window — for all imports together. The import screen shows what is
  left; a larger plan raises it. When it is used up the readings stop and say
  so, the statistics are already in, and live readings carry on unaffected.
- **Your plan's full-resolution window.** Readings older than it are skipped,
  so the readings start there. The hourly history is kept for ten years on
  every plan.
- **The tag limit and the storage cap**, as for live data. An imported entity
  uses a series like a forwarded one, which is why only entities you keep
  history for can be imported. It is imported into the series its live
  readings go to - for an entity you have renamed, the one its history is in
  (see [When you rename an entity](#when-you-rename-an-entity)).

Running an import twice stores nothing twice: Tag Historian skips an hour or a
reading it already has for that series, and what it skips costs no allowance.

Reading the statistics uses `statistics_during_period`, Home Assistant's own
query for them, though not a published API. Should it change, the
`recorder.get_statistics` action returns the same rows, and the nightly test
run against the newest Home Assistant is there to notice first.

## What one entity costs

One selected entity is exactly one Tag Historian series — no more, no
asterisks. The integration never makes a second series for the same entity, so
the count on the review screen is the count you will be billed for.

An entity you choose for the first time, in the setup or later, sends the state
it is in at once, with the time Home Assistant last updated it. So its series is
there from the start, also for a setting that stays the same for days. After that
it sends what changes, and no reading while nothing changes,
[a production line that stands still](#while-a-production-line-stands-still)
included. A changed attribute is a change as well: the same state is sent once
more. (When Home Assistant starts it takes every state anew, so each entity
is sent once then as well, with that time.) An entity that was sent before, and
that you choose again, sends what Home Assistant's recorder has of it since then,
and those readings count against your daily allowance.

Only the entity's own state is sent as a reading, never its attributes. Two
attributes go along to describe it: the friendly name, which becomes the
series' description, and the unit of measurement, which becomes its unit -
what Tag Historian Explorer labels the chart with. Rename the entity in Home
Assistant and the description follows with its next reading. Two more say
whether it is a meter: its state class, and a `total`'s last reset. A
`total_increasing` sensor, and a `total` with a last reset, becomes a meter
in Tag Historian by itself, with its use per hour, day and month; a `total`
without one may go down as well as up — energy bought less energy sold — and
stays a level. An entity's last reading before it goes quiet is never one the
minimum interval skipped. The newest one held back is sent once the interval is
up, with its own time: a power that went to 0 is 0 rather than what it was a few
seconds earlier, and the door that was opened and closed is closed. (One whose
value is the one sent last is not, except a meter's: it says nothing new.) A
sensor that changes about as often as the interval, or in short bursts, sends
more than it did before version 2026.16.0, at most twice as many. A reading is
therefore a number, or one of a small set of words that *are* a number in
disguise: `on`/`off` for a light, a switch, a fan, an automation, a helper or a
binary sensor, `open`/`closed` for a cover, `above_horizon`/`below_horizon` for
the sun. Those become 1 and 0.

Everything else stores nothing at all, and the ones that catch people out are
worth naming:

| Entity | State | What is stored |
|---|---|---|
| `sensor.outdoor_temperature` | `21.5` | 21.5 |
| `binary_sensor.heat_pump_running` | `on` / `off` | 1 and 0 |
| `climate.living_room` | `heat`, `cool`, `off` | nothing |
| `person.you` | `home`, `Work`, `not_home` | nothing |
| `lock.front_door` | `locked`, `jammed`, `open` | nothing |
| `sensor.house_mode` | `home`, `night`, `away` | nothing |

The last three are the reason the rule is about the *domain* rather than the
word. A lock, a person and a plain sensor can each report a word we recognise
and several we do not, so translating the ones we recognise would produce a
chart that jumps to 1 for one state and shows nothing for the rest — a series
that looks like data and is not. Storing nothing at all is the honest answer,
and each of those state changes moves the **readings dropped** counter, which
also names the offending entity in its attributes. If you want a number out of
one of these, make a
[template sensor](https://www.home-assistant.io/integrations/template/) that
exposes it as its own entity, and select that.

An entity that is `unavailable` or `unknown` when you open the picker is still
listed, and one you have already selected stays selected. Its state right now
decides whether there is a reading to send, never whether you are allowed to
choose it.

`unknown` and `unavailable` are never sent as a value, and never counted as
dropped either: they are Home Assistant saying it has nothing to report, and Tag
Historian never stores an invented zero. An entity that a production line goes
by [is marked as lost](#while-a-production-line-stands-still) when it has been so
for five minutes.

### Power sensors more often

**Send power sensors more often** is a box on the Choose screen, off until
you tick it. Ticked, every selected entity whose device class is `power` and
whose unit is W or kW is sent at most once every 2 seconds instead of once per
minimum interval. Everything else keeps the minimum interval. It goes by what
Home Assistant says the entity is, never by its name: a sensor in VA, an
energy meter in kWh and a template sensor with no device class are not power
sensors here. If you have set the minimum interval to 2 seconds or less, the
box changes nothing, and the review screen says so.

It is for [Loads](https://taghistorian.com/docs/loads) in Tag Historian, which
finds an appliance - a spa heater, a car charger, a water heater - by the step
it makes in your house's total power. With a reading every 10 seconds, two
appliances that draw nearly the same are sometimes taken for each other; with
one every 2 seconds they are told apart far better. A Tibber Pulse and most
P1 readers report every second or two, so 2 seconds keeps nearly all of it.

It costs readings, and the review screen does the sum with your own plan's
numbers before anything is sent. One sensor at one reading every 2 seconds is
at most 43 200 readings a day; at the default 10 seconds it is at most 8 640.
The review screen's line reads, for ten entities of which one is a power
sensor: 9 x 8 640 + 43 200 = 120 960 readings a day at most, and what share of
your plan's daily allowance that is. "At most" assumes every entity changes
as often as it is allowed to be sent; a sensor that changes less costs less.

The box never takes your selection past your plan's daily reading allowance.
When that sum is more than your plan allows a day, the box does not take
effect, and the review screen says so in numbers - for example "At 2 seconds
these sensors could send up to 60 480 readings a day; your plan allows
55 000." The line above it is then the sum at the minimum interval, which is
what will be sent, and the box is saved unticked. Unticking entities later does
not bring 2 seconds back by itself: to use it, untick some entities under
Configure and tick the box again.

The same sum is done again while the integration runs - when it starts, once
Home Assistant has finished starting, and every time it reads your plan's
numbers (every 15 minutes) - because the selection and the plan can change
after the screen: your plan's allowance goes down, or a selected entity
becomes a power sensor. When the sum no longer fits, every entity is sent at
the minimum interval, power sensors too; the log says so once and a card in
**Settings → Repairs** says why, with the numbers. When it fits again, the
power sensors go back to every 2 seconds by themselves and the card goes away.

The catch-up after an outage reads a power sensor back at the same 2 seconds.
When Home Assistant starts while Tag Historian cannot be reached, the sum is
done with your plan's allowance as it was last read, so power sensors are not
thinned out to the minimum interval until it answers; from then on the answer is
what counts. Before any plan has been read, they keep the minimum interval.
The history import does not: it keeps the minimum interval for every entity.

### While a production line stands still

This is for you who have built a production line in Tag Historian. Without one,
no reading is sent while nothing changes, and Tag Historian is asked every quarter
of an hour whether there is one.

A line has to know within minutes whether its machines stand, or whether Home
Assistant has lost its power or its network. Home Assistant reports a state when
it changes, so while a whole line stands still there may be nothing to send, and
from Tag Historian's side the two look the same. So when nothing has been sent for a
minute, Home Assistant tells Tag Historian that it is there, and that every
entity is as it was last sent. That is no reading, and it takes nothing of your
daily reading allowance. It begins within about a quarter of an hour after you
have built your first line.

It is not said while readings wait to be sent, while Tag Historian has asked for
a pause, or without a connection, and never afterwards for the time before. Nor
is it said while the series of an entity the line goes by ends on another state
than the entity is in. That happens when the clock was ahead: a reading stamped
more than ten minutes ahead is not stored. The state is then sent once more when
the clock is right, and after that it is said again.

When Tag Historian has heard nothing for some minutes, the line says that it does
not know. Nor does it know once a reading has been refused because your daily
reading allowance is spent, for then nothing is sent until there is room again.
Readings that waited are sent afterwards, but where there is none for some
minutes the line still does not know.

**When a device is gone**, the line is told. An entity it goes by that has been
`unavailable`, `unknown` or removed for five minutes is marked as lost: its
series gets one more reading, with the last value, the time contact was lost and
the status that says so. From that time on the line says that it does not know
whether the machine runs. Without the mark, a machine that was running would seem
to run for as long as its device is gone. The value in it counts for nothing: it
sets off no alarm, and a chart leaves it out until you choose **Show Bad
Quality**. When the entity is back its state is sent at once, also when that is
the one from before.

- A mark is one reading of your daily allowance, for each entity and each time it
  is lost.
- Nor is anything known of a device while Home Assistant itself is away. One that
  is not back when Home Assistant has started is marked five minutes after that
  was last there, or half a minute after the start if it was away for longer. The
  mark has the time of the start. After a power cut it may be marked as early as
  half a minute after the start.
- An entity you take out of the selection is marked as well if a line goes by it,
  for nothing says any more what its machine does. When you choose it again, its
  state is sent at once and what it did meanwhile is read back from the recorder.
  Its series stays marked as lost until the first change in that time or, if
  nothing changed, until you choose it again.
- A meter or a counter is not marked: what it has counted is as true while nobody
  can read it.
- An entity that no line goes by is not marked. Its series keeps the last value,
  and an alarm such as *No data for* is what tells you.

It cannot see what Home Assistant does not know. If a gateway dies and Home
Assistant goes on showing the last states, they are taken for true here as well,
and a machine that ran when it died seems to run on. Whether a lost device
becomes `unavailable` is up to the integration it belongs to. An entity you have
set up through MQTT keeps its last state when its device falls silent, unless you
have given it an `availability_topic` where the device's last will or its gateway
says that it is gone, or `expire_after` if the device sends at regular intervals
([the settings are described here](https://www.home-assistant.io/integrations/sensor.mqtt/)).
And if the device's messages are not retained, the entity is `unknown` after a
start of Home Assistant until the device sends again.

Three attributes on the **readings sent** sensor tell what it does:
`signs_of_life`, how many times a line has been told that Home Assistant is there,
since it started; `no_sign_of_life_because`, why it is not told so although
nothing is sent; and `told_as_lost`, the entities that are marked as lost.

## When you rename an entity

A series is named after its entity's id: `sensor.energy_meter` is stored as the
series `sensor.energy_meter`. Rename the entity in Home Assistant and this
integration follows it. The selection is updated to the new id, and readings
keep arriving - before version 2026.11.0 they stopped without a word, because
the integration was listening for an id that no longer existed.

The history follows as well, in one of two ways:

- **With "Rename tags when entities are renamed" switched on** (on the Choose
  screen, and under Configure later), the integration asks Tag Historian to
  rename the series to the new id straight away. Nothing is copied or moved:
  the readings from before stay where they are stored and read under the new
  name, and it is still one series. If the new id already has a series of its
  own - you replaced a meter and gave the new one the old one's id - the two
  are merged into one history under that name, and the merged-in one stops
  counting against your plan. If Tag Historian cannot be reached, the
  integration asks again later; the readings go on into the old series
  meanwhile.
- **With it off** (the default), the readings go on into the series the entity
  already has, so nothing is lost and no second series is started, and a
  Repairs card asks what you want: rename the series and keep its history, or
  start a new series under the new id and leave the history under the old
  name, which takes one more series on your plan. For a replaced meter, the card
  asks whether to merge the two histories or keep them apart.

Tag Historian keeps the old id as a *former name* of the series. Anything still
sent under it - a script, Home Assistant's built-in `influxdb` integration - is
stored in the renamed series, and a chart or a query that asks for the old name
gets the renamed series. Both can be undone in Tag Historian Explorer, under
**Tags**: a rename by renaming the series back, a merge with **Separate** next
to the name under **Former names**.
Readings are never adjusted: a replacement meter that started from zero still
shows the drop where the two histories meet.

What is still on its way when you rename an entity goes with it, into the
series its readings go to: readings held over a restart or an outage, the ones
read back from the recorder afterwards, and a history import that is running,
which carries on under the new id. An entity renamed before you import its
history has it imported into that series as well, so the import does not
start a second series beside it either - and once the series has the new
name, the import still stops where its live readings began under the old one.
If you chose a new series on the card instead, or to keep a replaced meter's
two histories apart, the import leaves that entity out: its history stays in
the old series, as the card says, and what comes after your choice arrives
live. The recorder is read where Home Assistant keeps the entity's history:
under the new id, where it moves the history when you rename an entity - or,
for a replacement meter given the old meter's id, under the id the new meter
had before, because Home Assistant then leaves both histories where they
were. While the merge waits - for your
answer on its card, or for Tag Historian to be reachable - nothing of the old
meter's is read as the new one's.

Renaming a device renames all of its entities at once, and each of them is
followed. So is a rename made while the integration reloads or waits for Tag
Historian to come back. A rename made while this integration is not running -
disabled, or not yet installed - is not seen: the entity simply stops arriving
under its old id.
Select it again under its new id, and rename the old series to the new id in
Tag Historian Explorer (**Tags**, open the series, **Rename**) to keep its
history in one piece - or, if readings under the new id have already started a
series, use **Merge into...** instead.

## When you replace a device

A new meter, plug or sensor comes with new entity ids, and a new entity id is a
new series. The integration notices when an entity you send is gone - removed
from Home Assistant, or unavailable for six hours - and exactly one other
entity looks like its successor: the same device class (an entity that has
none is never offered), unit and state class, in the same area or on a device
of the same name, reporting now, and not there beside the old one for more than
a day. It then puts a card in **Settings → Repairs** that asks whether the old
entity was replaced by the new one; opened, it is headed "Replaced? Keep its
years in Tag Historian". Nothing is done until you answer it.

- **Yes** asks Tag Historian to give the old series the new entity's id - or,
  when the new entity has a series already, to merge the two - and then sends
  the new entity in place of the old one. Nothing is copied or moved, the old
  id becomes a former name of the series, and it can be undone in Tag Historian
  Explorer under **Tags**. If Tag Historian cannot do it just then, nothing is
  changed and the card stays. The answer looks again first: if the old entity
  reports again by then, or the new one is gone or no longer its one successor,
  nothing is changed and the card is removed - or, if you had ignored it, left
  ignored.
  A reading of the old entity the integration still holds when you answer -
  waiting because the day's allowance was spent before the device went, or
  read back from the recorder after an outage and not delivered yet - is sent
  to that one series too. What the old entity recorded during an outage is
  read back while its card waits, also when Home Assistant was restarted or
  the entry reloaded after the entity was removed. What had not been read back
  of it when you answer is not read afterwards, and `gaps_not_read_back` on
  the "readings dropped" sensor counts that - only when the recorder did hold
  a reading of it that had not been read.

  What the new entity measured between the old one's last reading and your
  answer - hours, or months for a card you had ignored - is read from Home
  Assistant's recorder and sent to the one series as well, when the new entity
  was not sent from here yet: from the newest reading of the old entity the
  integration has sent or still holds, or from when the new entity was created
  if that is later. That includes what a new device measured while the old one
  was still listed - fitted before Home Assistant marked the old one
  unavailable, or before you deleted it. It is sent oldest
  first, at the pace your minimum interval gives live readings (the power
  sensors' own, if you send those more often), and before anything newer of
  it. Those are your live readings arriving late: they count
  against the day's allowance, and when that is spent they wait until there is
  room again.
  Tag Historian is asked first how new its newest reading of the series is, and
  nothing older than that is sent, so nothing is stored twice; if it cannot
  say, nothing of the stretch is sent and `gaps_not_read_back` counts it.
  `backfilled_from_recorder` on the "readings dropped" sensor counts what was
  read back.

  What the recorder no longer has cannot be read: it keeps a number of days
  (`purge_keep_days`, ten unless you set another), and only the entities it
  records. A stretch that began before those days is read as far back as they
  go, and `gaps_not_read_back` counts it. It cannot be added afterwards either:
  the history import only takes what is older than the first reading Tag
  Historian received live (see [Import your history](#import-your-history)),
  and for this series that is one of the old entity's. So is what a new entity
  that you had already selected measured before you selected it: that one has
  nothing read back, and the card says so.

  The answer needs the entry to be running. During a reload it waits, up to
  half a minute; for an entry that is disabled, or is waiting for a new key,
  it changes nothing and says so, and the card stays. One case differs: if no
  Tag Historian entry was enabled when Home Assistant started, the
  integration is not loaded at all, and Home Assistant shows a confirmation
  in place of the two choices. Confirming it changes nothing and removes the
  card, and the card comes back a few minutes after you enable the entry, if
  the replacement is still found.
- **No, they are two devices** changes nothing, and you are not asked about
  those two again.
- **Ignore** is Home Assistant's own, and it keeps it, until you stop sending
  the old entity.

There is no card when two entities could each be the successor, when one new
entity could succeed two old ones, for an entity without a device class, or for
an entity that was removed before this version had seen it; join those by hand,
as in
[Replace a device, keep its history](https://taghistorian.com/docs/replace-device).
For a meter, also record the replacement in Explorer (**Meter replaced at…** on
the series), so the jump from the old meter's reading to the new one's is not
counted as use. Nothing is changed in Home Assistant itself: its own statistics
and its Energy dashboard stay as they are.

## In your language

The dialogs, the Repairs cards, the `tag_historian.import_history` action and
its refusals are in **English, Swedish, German, Spanish, French and
Portuguese** (Brazilian Portuguese, shown for Home Assistant's other
Portuguese too). They follow the language of your Home Assistant profile, as
the rest of Home Assistant does; any other language gets English. This page
names the boxes and menus by their English labels.

Three things read the same in every language, on purpose:

- **The names of the sensors it adds** (under *Sensors it adds* below). The
  dialogs and this page point at them by name, and their entity ids do not
  depend on the language. The Unusual binary sensors and the event
  entities of runs are named in your language; their entity ids are the same in
  every one, and so are the event types and attributes an automation reads.
  What `sensor.tag_historian_history_import` reads - idle, running, finished,
  stopped - is translated where Home Assistant shows it; its state, which an
  automation compares against, is the English word.
- **The history import's notification**, which is in English for now.
- **What Tag Historian itself answered**, where a card or a refusal quotes it.

A few words inside a sentence - the counted categories on the Choose screen
("18 energy and power, 9 on/off states"), what the review screen says of the
power sensors, and parts of the cards about a renamed or a replaced entity -
are put together by the integration and not by your browser. Those are in the
language Home Assistant itself is set to, under **Settings → System →
General**, which on most installs is the same as yours.

## Tell me when the washing machine is done

From version 2026.17.0. Tag Historian finds the runs of what you have told it
about, and the integration gives each an event entity. When a run has
finished, the entity fires `run_finished`, with how long the run was and what
it used. Two things have runs:

| In Tag Historian | For | Its entity here |
|---|---|---|
| **A machine**: a power series with *running above* so many watts | An appliance with a smart plug of its own - a washing machine, a dishwasher. Its whole programme is one run | From the power sensor: `event.washing_machine_power_run` for `sensor.washing_machine_power` |
| **A load**: a step in a power series, on the Loads page | An appliance found in the whole house's power - a water heater, a car charger, a heat pump's compressor | From the load's name: `event.water_heater_run` for *Water heater* |

A washing machine heats, turns and rests, so in the house's power it is only
its heating that is found. Give it a plug and make it a machine: on Tag
Historian's Tags page, open the plug's power series, have its runs counted
when it is above for example 10 W, and set the machine's shortest stop to
longer than the pauses in a programme. The entity is here within half an hour, or at once when you
reload the integration.

Then the automation, with your own entity and your own phone:

```yaml
automation:
  - alias: "The washing machine is done"
    triggers:
      - trigger: state
        entity_id: event.washing_machine_power_run
        not_from: "unavailable"
    conditions:
      - "{{ trigger.to_state.attributes.event_type == 'run_finished' }}"
    actions:
      - action: notify.mobile_app_your_phone
        data:
          title: "The washing machine is done"
          message: >-
            It ran for {{ (trigger.to_state.attributes.duration / 60) | round }} min
            {%- if trigger.to_state.attributes.energy_kwh is defined %}
            and used {{ trigger.to_state.attributes.energy_kwh | round(2) }} kWh
            {%- endif %}.
```

`not_from: "unavailable"` leaves out the entity coming back after a restart,
which is no new run. On a Home Assistant whose automation editor has the
trigger **Event received**, that does the same without YAML: choose the entity
and *Run finished*.

| Attribute | What it says |
|---|---|
| `event_type` | `run_finished`, `run_revised` or `run_withdrawn` (below) |
| `start`, `end` | When the run started and ended, in UTC |
| `duration` | Its length in seconds |
| `energy_kwh` | What it used, in kWh. Left out when Tag Historian does not know: the series is not in W, kW or MW, or it was silent or away during the run |
| `end_clear` | `false` when the end was not seen as such: it seems to have finished |
| `run_id` | The run's id in Tag Historian. `replaces` is there too when a revised run takes the place of one, or of a part of one, fired under another id |

How soon, and how sure:

- **A machine**: when it has stood still for its shortest stop, plus up to
  about ten minutes.
- **A load with an alert that is on** in Tag Historian, such as *when it
  finishes a run*: usually within ten minutes of the end.
- **Any other load**: after the hour the run ended in, so some minutes to
  more than an hour later. Turn an alert on for the load to have it sooner.
- **Once.** A run is fired once, across restarts. The integration writes down
  that it is fired before it fires it: a Home Assistant that stops in that
  instant has lost the event rather than fired it twice. A run that ended more
  than six hours before it is first seen is not fired, nor is anything from
  before the integration first saw the load or the machine.
- **A run can be found otherwise later**, when readings arrive late or you
  change it on the Loads page. `run_revised` then says what holds now, and
  `run_withdrawn` that it is no run any more. An automation that asks for
  `run_finished`, as the one above, sees neither.
- **A blip is a run too.** A machine that goes above its watts for a moment has
  had a run, and the message says 0 min. To hear only of real programmes, add a
  condition to the automation, for ten minutes or more:
  `"{{ trigger.to_state.attributes.duration >= 600 }}"`.
- **Each run by itself.** A load that switches on and off through a heating
  period fires every time. A run that ended only because its readings stopped
  is not fired, and neither is a machine that is only on or off, without a
  power. At most 20 machines get an entity: those whose watts were set first.
- **What it costs.** One small question every five minutes - every half hour
  while there is no load and no machine - and none of your readings
  allowance. While nothing has changed the answer is empty.
- A load renamed in Tag Historian keeps its entity id. So does a machine whose
  power series is renamed, or continued by the series of a new plug
  ([When you replace a device](#when-you-replace-a-device)). Delete the load or
  the machine there, and its entity goes.

## Tell me when the freezer is unusually warm

From version 2026.17.0. When Tag Historian has about 13 months of a series, it
learns what is normal for it - at that hour of the day, that kind of day, that
time of year or that outdoor temperature - and tries that on the series' own
past. Where it holds, every finished hour is judged against it, and the
integration has a binary sensor of the entity: **on** (Problem) while the
latest finished hour was outside its limits, **off** (OK) while it was inside.
You set no threshold.

**The sensors are off until you want one**, since a large home can have over a
hundred. Under **Settings → Devices & services → Tag Historian → entities**,
look for *Unusual: Freezer temperature*, among the disabled ones, and enable
it; Home Assistant has it running within a minute. If it is not in the list,
Tag Historian has no range for the entity yet.

```yaml
automation:
  - alias: "The freezer is unusually warm"
    triggers:
      - trigger: state
        entity_id: binary_sensor.freezer_temperature_unusual
        from: "off"
        to: "on"
    conditions:
      - "{{ trigger.to_state.attributes.side == 'above' }}"
    actions:
      - action: notify.mobile_app_your_phone
        data:
          title: "The freezer is unusually warm"
          message: >-
            {{ trigger.to_state.attributes.value | round(1) }} {{ trigger.to_state.attributes.unit }}
            last hour. Normal then is
            {{ trigger.to_state.attributes.normal_low | round(1) }} to
            {{ trigger.to_state.attributes.normal_high | round(1) }}.
```

**This is not a safety alarm.** It is about an hour that is over, some ten to
twenty minutes after it ended. For food that must not thaw, keep an automation
of your own on the temperature itself as well.

| Attribute | What it says |
|---|---|
| `value`, `unit` | What was judged: the hour's average, or for a meter what it added in the hour |
| `side` | `above` or `below` for an unusual hour, otherwise empty |
| `low`, `high` | The limits: an hour below `low` or above `high` is unusual. They are the normal range widened by the sensitivity of the series' Unusual alert in Tag Historian |
| `normal_low`, `normal_high` | The normal range itself: eight in ten such hours lay between them |
| `hour`, `hour_end` | The hour that was judged, in UTC |
| `reasons` | What chose the limits: `time_of_day` always, `day_type` or `day_of_week`, and `season` or `weather` |
| `outdoor_temperature` | For an hour judged by the weather: the outdoor temperature, in °C, that chose its limits |
| `held` | `true` when the entity reported nothing in the hour and was judged at the value it held |

- **Never a guess.** When the latest hour was not judged the sensor is
  **unavailable**, not left at what it last said: too few readings, weather
  that had not arrived, a Tag Historian that could not be reached, or one that
  has just restarted. The automation above tells you once, when the sensor
  goes from **off** to **on**: `from: "off"` keeps it from telling you again
  when the sensor comes back to **on**. So a freezer that turned warm while the
  sensor was unavailable is not told of; look at the sensor, or leave that
  line out and be told at each return.
- **One hour, not the alert.** Tag Historian's own Unusual alert waits for
  three such hours in a row. To wait here too, put `for:` on the trigger.
- **It follows the Unusual alert's settings.** Turn that alert off for a
  series on Tag Historian's Alarms page, or for the account, and the sensor is
  unavailable from the next hourly check.
- **What it costs.** One question every ten minutes while a sensor is enabled,
  otherwise one an hour, and none of your readings allowance. So the first
  sensor can take up to an hour to be listed after Tag Historian has judged.
- The entity id is the entity's own with `_unusual` after it, in every
  language. A sensor goes away when you stop sending its entity.

## Sensors it adds

| Sensor | What it is |
|---|---|
| `sensor.tag_historian_tags_used` | Series in use on your account, with the limit as an attribute |
| `sensor.tag_historian_readings_today` | Readings stored today, against your daily allowance |
| `sensor.tag_historian_readings_sent` | Readings this integration has delivered |
| `sensor.tag_historian_readings_queued` | Readings waiting to be sent right now |
| `sensor.tag_historian_readings_dropped` | Readings that did not arrive, and why, in the attributes |
| `sensor.tag_historian_history_import` | Where a history import is - which phase, statistics or readings - with its counts as attributes |

`sensor.tag_historian_readings_dropped` is there on purpose: nothing is dropped
silently, so if data is missing there is always a counter that moved. Its state
adds up every way a reading can fail to become history:

| Attribute | What it counts |
|---|---|
| `dropped_over_quota` | Refused because it needed a series your plan has no room for, or refused for good for another reason that `last_error` names: a reading sent under the name of a computed tag, which takes no readings (in the log too, at most once an hour), an account that may not write just now, a batch Tag Historian could not take (`400`), or a reading it answers with an error every time |
| `dropped_queue_overflow` | Evicted from a full buffer, oldest first. During an outage they are read back from the recorder once Tag Historian answers again, while the recorder still has them; while today's reading allowance is spent they are over the allowance, and as a rule are not |
| `dropped_on_shutdown` | Neither delivered nor saved when the integration stopped, because the save failed |
| `dropped_mid_write` | May or may not have been stored, and nobody can say: their request never came back, or Home Assistant crashed, and Tag Historian could not tell what it has |
| `dropped_not_a_number` | The entity reported a word this integration cannot store |
| `dropped_ahead_of_clock` | Refused because it was stamped more than ten minutes ahead of Tag Historian's clock: the clock or the time zone of the machine Home Assistant runs on is wrong. No plan changes that |

`entities_storing_nothing` names the entities behind `dropped_not_a_number`, so
a chart that stays empty says why. `dropped_rate_limited` is on the attributes too but
is deliberately *not* in the total — those are the readings your minimum
interval skipped for a newer one, or that only repeated the value sent last,
which is what you asked it to do. A reading held back and then sent is not among
them (except around a restart, or a change of the interval, where the catch-up
can send one that was counted). Two more attributes are not
losses but what happened next: `backfilled_from_recorder`, readings read back
from the recorder to fill a gap, and `restored_after_restart`, readings saved
at the last stop and sent after it. `gaps_not_read_back` counts gaps, of one
entity each, that the recorder could not be read for in ten tries, half a
minute apart, or had not finished writing by then (it writes nothing until Home
Assistant has started, and each try waits a minute for that), and three things
about a replaced device ([When you replace a device](#when-you-replace-a-device)):
the gap of the old entity, when the recorder held a reading of it that had not
been read back when its card was answered; what the new entity measured before
it was sent, when that began before the days the recorder keeps; and the same
stretch when Tag Historian could not say what it already had of it. How many
readings were in them nobody knows, so it is not part of the total. Live readings wait
behind those tries.

The counters keep their values across a reload, so fixing a Repairs card does
not erase the evidence of what it was telling you about. The ones that make up
the total keep them across a Home Assistant restart too: they are saved with
the buffer, within five minutes of a loss. Removing the integration clears them.

## When something goes wrong

Everything below that needs your attention shows up in **Settings → Repairs**.

| What happened | What the integration does |
|---|---|
| Your API key was revoked | Asks for a new one through Home Assistant's normal re-authentication card, and stops retrying the dead key meanwhile. With another key each entity sends the state it is in once more |
| Some readings exceed your plan's series count | Names the series, counts the readings that were lost, keeps sending everything else, and offers to reopen the picker so you can deselect. Within a quarter of an hour of there being room again, each of them sends the state it is in, without waiting for it to change |
| Today's reading allowance is spent | Holds the newest readings — through a restart too — and waits as long as the API asks; it does not hammer a closed door. What no longer fits in the buffer meanwhile is over the allowance: counted, and as a rule not sent later. That leaves no entity on an older value: its present state is sent when there is room again. If you move to a plan with a larger allowance, it sees that within about a quarter of an hour and sends again, or at once if you reload the integration |
| Tag Historian is busy, cannot check your key just now, or cannot be reached | Holds the readings and tries again. When Tag Historian answered (busy, or unable to take them just now: `429` or `503`), it waits as long as the API asks (half a minute when the answer names no wait, as a gateway's `503` may not), and raises a card only if that goes on for half an hour; that card never mentions your plan, because this is not about your plan. When nothing answers at all (your network or the host is down), or a gateway in front of Tag Historian answers `502` or `504` in its place, there is no wait to honour: it tries again half a minute after each failed attempt and raises no card (but for a start at which nothing answers for half an hour); the `last_error` attribute on the **readings dropped** sensor says why. A key Tag Historian could not check (it answers `503` with reason `sign_in_unavailable`) is not a key it refused (`401`), and the integration never asks you for a new one for it |
| Tag Historian answers with an error of its own (`500`, or anything else that says nothing about the readings) | Holds the readings and tries again half a minute later, in smaller and smaller batches - asking first whether the batch was stored after all. A single reading that gets an error every time while another is taken is let go of and counted as `dropped_over_quota`; so is, after an hour of it, one that others wait behind and there is none to try beside. While nothing but errors comes back, whatever is sent, it goes on trying, and lets go of a batch, counted, only after a day of that. When readings are taken again, each entity that lost its newest one this way sends its present state. A card is raised when it has gone on for half an hour |
| The machine's clock is ahead | Tag Historian does not store a reading stamped more than ten minutes ahead of its own clock. The integration counts it as `dropped_ahead_of_clock` and writes a warning with both times in the log, at most once an hour; it raises no card and does not send the reading again. The other readings are stored. Once the clock is right, new readings go through at once, and within half an hour each entity that had one refused sends the state it is in |
| Your account cannot write yet | Shows Tag Historian's own explanation, word for word. Readings are not held meanwhile; once the first one is taken, each entity that had one refused sends its present state |
| **Send power sensors more often** no longer fits your plan's daily reading allowance | Sends every entity at the minimum interval, power sensors too, and says why on a card with the numbers; goes back to every 2 seconds by itself when the sum fits again - see [Power sensors more often](#power-sensors-more-often) |
| An entity you send was renamed | Follows it and keeps its readings arriving in its history; renames the series in Tag Historian if you switched that on, or asks you on a card - see [When you rename an entity](#when-you-rename-an-entity) |
| An entity you send is gone, and one new entity looks like its successor | Offers, on a card, to keep the old series' history under the new entity; nothing is changed until you answer - see [When you replace a device](#when-you-replace-a-device) |

## When the connection or Home Assistant goes away

When Home Assistant stops — a restart, an update, a reboot — or when the entry
is reloaded because you changed the options or fixed a Repairs card, three
things happen before the buffer is let go of:

- a request that is already on its way out gets up to five seconds to finish,
  so a stop or a reload landing mid-write normally **delivers** those readings
  rather than losing them;
- whatever is still buffered gets a last few delivery attempts;
- and anything that will not go is **saved** to Home Assistant's `.storage`
  (`tag_historian.<entry>.forwarder`), with how far Tag Historian had
  acknowledged each entity, and sent when the integration starts again. The
  file is bounded like the buffer — at most ten thousand readings and one
  request, a few megabytes — and is written when the integration stops, when
  writes start or stop failing, when it could not be settled what was stored,
  and otherwise at most every five minutes, not on every reading, so it does
  not wear an SD card.

Both of those apply to both ways out, and that is worth stating because the two
are not the same underneath. Home Assistant cancels an integration's background
tasks *before* it announces that it is stopping, and a write in flight is one of
those tasks — so the wait has to be booked earlier than the stop announcement,
not in response to it. An integration that only handled the reload would give
you the full five seconds on the rarer event and nothing at all on the one that
happens every time you restart.

No request is started later than six seconds into a stop, and the buffer is
saved before the last requests as well as after them, so that a stop that takes
too long and is cut off - or killed - loses nothing either.

A request that does *not* finish in that window, and any other whose answer
never came — a timeout, a connection that broke off — may or may not have been
stored, and the live write endpoint does not promise to recognise a copy. So
its readings are kept, through a restart too, and before anything more is sent
Tag Historian is asked how new its newest reading of each series is: what it has is not sent
again, and what it does not have is. (That it does not have them is believed
only two minutes after the request, and the readings wait until then: a gateway
may still be about to hand the request over.) An error in answer to that
question is waited out like any other, for a day. If it cannot say — a `403`
for an hour, as from a proxy that does not let the question through, or a list
that gives no usable time — the readings are not sent again, and counted as
`dropped_mid_write`. That counter can *overstate* the loss, because some of
them may have landed. That is the direction chosen on purpose: an overstated
loss gets asked about, an understated one is invisible. Each of those entities
then sends its present state once more, so that none is left on an older value.

When Home Assistant is up before your connection is, the integration listens
and holds its readings from the start, asks once a minute whether Tag Historian
can be reached, and sends them once it can. If that takes more than half an
hour, a card says so: a mistyped address looks no different. An error in answer
to that question, or a page that is no answer to it, is an answer, and the
readings are sent. (At the start itself, a `403` is not: Home Assistant then
tries the setup again, and what was held is saved.)

The buffer is also bounded — during a long outage the oldest go first and
`dropped_queue_overflow` moves. They are not gone: the recorder still has
them. For every entity the integration keeps the time of the last reading Tag
Historian acknowledged, and after a gap — an outage that overflowed the buffer,
a restart, a stretch with the integration disabled — it reads the recorder for
what lies between that reading and the oldest one it still holds, and sends
that first, oldest first. After a restart it also reads what came after the
readings it had saved, before it sends any new one. That is your live data
arriving late, so it counts
against your daily reading allowance like any other reading; a long gap can
take more than a day's allowance, and then it waits for the allowance like any
reading does.

While the connection is away Home Assistant does not say
[that it is there](#while-a-production-line-stands-still) either, and does not
make up for it afterwards: a time in which nothing changed and nothing got
through is a gap in Tag Historian, not a line that stood still. A device that was
lost meanwhile is marked once the connection is back, with the time it was lost.

What it reads back is what the recorder still has: Home Assistant purges states
after 10 days by default. An entity you have excluded from the recorder has
nothing to read back; if it has changed since, its present state is sent. And
readings let go of while today's allowance is spent are, as a rule, not read
back. Those are over the allowance, not lost to an outage, and reading them back
at midnight would put the new day's readings behind them — every day, for an
account that sends more than its allowance. The buffer still holds the newest of
them and sends those when there is room again. (Two exceptions: an entity that
is still catching up on an earlier outage when the allowance runs out has its
readings read back as usual, so none of that outage is lost. And after a restart
or a reload while the allowance is spent, readings let go of from then on may be
read back too.)

It does not re-send a reading Tag Historian may already have, except an entity's
present state when nobody can say whether that was stored. If Home Assistant did
not shut down cleanly — a crash, a power cut — Tag Historian is asked what it
has in the same way, and everything newer is read back from the recorder, but as
a rule not what was let go of while the allowance was spent.
(The recorder loses its own last few seconds to a power cut, and the readings
of an entity you have excluded from it cannot be read back. With a minimum
interval of 0, an entity with several readings in the very second of Tag
Historian's newest may have only one of them there; the others are counted as
`dropped_mid_write`. With a longer one, the same goes for one reading the
interval held back within that second, if it said something new and nothing
newer took its place. And a request that was on its way when Home Assistant
crashed, and is held up by a gateway until after the question, may be stored
twice.) If Tag Historian
cannot say, what may have been sent since the last save — at most about six
minutes before the crash, and what it was still catching up on — is counted as
`dropped_mid_write`, and the rest is read back.

## Development

```bash
pip install -r requirements_test.txt
python -m pytest
python -m ruff check .
```

The tests run against the exact Home Assistant version pinned in
`requirements_test.txt` — the same minor release whose floor `hacs.json`
claims — and CI runs them a second time, nightly too, on the newest
`pytest-homeassistant-custom-component` and the Home Assistant it carries,
which needs a newer Python than the pin.

On **Windows** the suite needs the two shims in `tests/conftest.py` — Home
Assistant's test harness assumes a Linux event loop, and both shims explain
themselves in place. CI runs Ubuntu, where neither is used.

## Also in this repository

- **[`python-client/`](python-client/)** — `taghistorian`, a small synchronous
  Python client for the Tag Historian API: writes (single and batch), reads,
  aggregated queries, CSV/Parquet export, and read-only listing of alerts and
  alert rules, with automatic retries that honour the server's `Retry-After`.
  Built for cron jobs and PLC bridges; `requests` is its only dependency. Not
  on PyPI yet — its README has the install-from-this-repository one-liner.
- **[`mcp-server/`](mcp-server/)** — `taghistorian-mcp`, an MCP server that
  lets Claude Desktop or any MCP-compatible host query your account: tags,
  history, aggregates, alerts. **Read-only by default** — the three write
  tools don't exist as far as the host is concerned unless you explicitly
  enable them. Its README explains the write gate before you turn it on.
- **[`influxdb-migration/`](influxdb-migration/)** — `taghistorian-influx-migrate`,
  a command-line tool that copies Home Assistant's history out of InfluxDB 1.x
  or 2.x into Tag Historian, under the names live forwarding uses, with each
  entity's friendly name and unit. Dry run first, a resume file throughout, and
  the daily allowance shared politely with live data. `requests` is its only
  dependency; installed from this repository.
- **[`grafana/`](grafana/)** — `home-assistant.json`, a Grafana dashboard for
  Home Assistant entities stored in Tag Historian: an entity dropdown and one
  chart per entity, in its tag's unit and under its friendly name, through
  Grafana Labs' Infinity data source.
- **[`collector/`](collector/)** —
  `ghcr.io/softi-dev/tag-historian-clients/collector`, the container image
  you run next to your MQTT broker, OPC UA server, Sparkplug B namespace or
  Modbus TCP devices. It connects outward only and buffers to disk when the
  uplink drops.
  **Source not included** — the collector is part of the proprietary
  product, built in its private repository and published under this one so
  that its image, documentation and issue tracker are somewhere public. What
  lives here is its README.
- **[`node-red/`](node-red/)** — `flow.json`, a Node-RED flow to import: readings
  to Tag Historian through the `influxdb out` node of node-red-contrib-influxdb
  or through a plain `http request` node, with small function nodes for what
  the S7, Modbus and OPC UA nodes send. It contains no key; its README says
  where yours goes.

The three Python packages each have their own README, test suite and Python
floor, the collector has its README and nothing to build, the dashboard and the
Node-RED flow are files to import, and everything ships on its own cadence —
they only meet in this repository.

## License

Everything in this repository is licensed under
[Apache-2.0](LICENSE). That covers these clients only — the Tag Historian
service itself is a separate, proprietary product.

---

Made by [Softi AB](https://taghistorian.com). Not affiliated with the Home
Assistant project or with InfluxData.
