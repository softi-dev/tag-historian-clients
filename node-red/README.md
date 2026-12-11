# Node-RED flow for Tag Historian

`flow.json` is a Node-RED flow that sends readings to
[Tag Historian](https://taghistorian.com) two ways. Use one of them:

- **Route A** - the `influxdb out` node of
  [node-red-contrib-influxdb](https://flows.nodered.org/node/node-red-contrib-influxdb),
  in its 2.0 mode. Tag Historian accepts the InfluxDB v2 write API, so the node
  works as it is.
- **Route B** - Node-RED's own `http request` node, posting InfluxDB line
  protocol. No extra package.

It also has three small function nodes that turn what the S7, Modbus and OPC UA
nodes send into the name and value both routes take.

The full guide, with what the settings mean and what the answers are:
[taghistorian.com/docs/node-red](https://taghistorian.com/docs/node-red).

## Import it

1. For Route A, install `node-red-contrib-influxdb` first: menu → **Manage
   palette** → **Install**. Without it the flow still imports, and Node-RED
   marks the two InfluxDB nodes as unknown; delete them if you only want
   Route B.
2. Menu → **Import**, select `flow.json` (or paste its contents), **Import**.
   It arrives as a tab of its own called *Tag Historian*.
3. Create an API key with the **Write** scope in Tag Historian Explorer, under
   Settings → API keys.
4. Give the flow the key. **The file contains no key**, and neither place
   below writes one into your flow file - Node-RED keeps both in its
   credentials file, so an export of the flow does not carry your key:
   - Route A: double-click the `Tag Historian` node, open its **Server**, and
     paste the key into **Token**.
   - Route B: double-click the *Tag Historian* tab, open **Environment
     Variables**, and paste the key into `TAGHISTORIAN_API_KEY`.
5. **Deploy**, then press the button on *One demo reading*. A tag called
   `nodered.demo.temperature` appears in Tag Historian. On Route B the last
   node shows `204` when the reading was written.

The demo reading is a different value each press. That is on purpose: a value
that has not changed is not stored a second time within the hour.

## Your own readings

Both routes take a message with a name in `msg.topic` and a number or
`true`/`false` in `msg.payload`. One name is one tag in Tag Historian, and
counts against your plan's tags. A name is letters, digits, `.`, `_` and `-`,
and starts with a letter. The flow replaces anything else with `_` and puts a
`t` in front of a name that starts with something else, which is what Tag
Historian itself does with a name: `Motor 1 Speed` is the tag `Motor_1_Speed`,
`1temp` is `t1temp`.

| Your node | What it sends | Wire it to |
|---|---|---|
| `s7 in`, one variable per message ([node-red-contrib-s7](https://flows.nodered.org/node/node-red-contrib-s7)) | `msg.topic` = variable name, `msg.payload` = value | *name and value* (Route A) or *line protocol* (Route B) |
| `s7 in`, Mode: All variables | `msg.payload` = `{ name: value, ... }` | *from s7 in (All variables)* |
| `Modbus-Read`, first output ([node-red-contrib-modbus](https://flows.nodered.org/node/node-red-contrib-modbus)) | `msg.payload` = the values read, in address order | *from Modbus-Read* - edit its names and scales |
| `OpcUa-Client`, READ or SUBSCRIBE ([node-red-contrib-opcua](https://flows.nodered.org/node/node-red-contrib-opcua)) | `msg.topic` = node id, `msg.payload` = value | *from OpcUa-Client* - edit its node ids and names |
| `mqtt in`, a number per topic | `msg.topic`, `msg.payload` | *name and value* or *line protocol* |

The S7, Modbus and OPC UA nodes are not in the flow, so it imports without
their packages. The three *from ...* nodes are wired to Route A; for Route B,
move their wire to *line protocol*.

Text values are skipped: Tag Historian stores numbers, and `true`/`false` as 1
and 0.

Every reading sent counts toward your plan's daily readings, so read a PLC no
faster than you need the history: one variable every second is 86,400 readings
a day. `s7 in` has a *diff* option that sends a variable only when it changes.

On Route B, many readings can go in one request: wire your node to *time of
reading* and put a `join` node (Mode manual, combine each *complete message*,
to create *an Array*) between it and *line protocol*. One request carries at
most 5,000 readings.

*time of reading* is what keeps each reading's own time while the `join` node
holds it: it sets `msg.time` to the moment the reading passed, in milliseconds,
and *line protocol* writes that time. A reading without `msg.time` gets the
time the request is sent - right for a reading sent at once, wrong for sixty
readings of one variable collected over a minute, which would all land on the
same instant. If your node knows better when the value was read, set
`msg.time` yourself, in milliseconds since 1970.

## When a write is refused

Route A's refusals arrive at the *A write was refused* node; Route B shows the
status under its last node and the answer in the debug sidebar.

| Status | What it means |
|---|---|
| `401` | No key, or a key Tag Historian does not know. |
| `403` | The key has the Read scope, or the account's email address is not confirmed. |
| `422` | Some readings would have made new tags beyond your plan's tags; those were dropped, the rest were written. |
| `429` | The plan's daily readings are used up; `Retry-After` says when to come back. |

The whole table is at
[taghistorian.com/docs/influxdb-line-protocol](https://taghistorian.com/docs/influxdb-line-protocol#responses).

## What it was run against

Both routes, the three *from ...* nodes and a `join` batch of readings taken
at one moment were run in Node-RED 5.0.10 with node-red-contrib-influxdb 0.7.0
against a Tag Historian API on the same machine, and the values read back
(2026-12-11). *time of reading* and the `t` in front of a name were added
after that run: their code was run on its own in Node.js, with readings held
as a `join` node holds them, and the lines it writes were sent to the API by
the product's test suite, not from Node-RED. The S7, Modbus
and OPC UA nodes themselves were not run - no PLC was at hand; what they send
was played to the function nodes from inject nodes, in the shapes their
documentation and source give.
