"""node-red/flow.json, the flow customers import, held to its shape.

The flow was run in a real Node-RED against a real Tag Historian API before it
was published (node-red/README.md says with which versions); this suite cannot
reach either. What it can do is hold the published file to the properties that
make it work and that a well-meaning edit would quietly break: it carries no
key and keeps both keys in Node-RED's credentials, it sends an API key the way
an API key is accepted (``Authorization: Token``, never ``Bearer``), it writes
to the InfluxDB v2 endpoint in milliseconds, it imports without the S7, Modbus
and OPC UA packages, and nothing in it sends a reading before somebody presses
a button.

Not a test of this integration's Python - it lives in this suite because this
suite is the one CI runs for the repository root.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

NODE_RED = Path(__file__).resolve().parent.parent / "node-red"
FLOW = NODE_RED / "flow.json"
README = NODE_RED / "README.md"
ROOT_README = NODE_RED.parent / "README.md"

API = "https://api.taghistorian.com"

# Node-RED's own nodes, which every installation has.
CORE_TYPES = {"tab", "comment", "inject", "function", "http request", "debug", "catch"}
# node-red-contrib-influxdb, which Route A asks the reader to install.
INFLUX_TYPES = {"influxdb", "influxdb out"}


def load() -> list[dict]:
    return json.loads(FLOW.read_text(encoding="utf-8"))


def of_type(node_type: str) -> list[dict]:
    return [node for node in load() if node["type"] == node_type]


def one(node_type: str) -> dict:
    found = of_type(node_type)
    assert len(found) == 1, f"expected one {node_type!r} node, found {len(found)}"
    return found[0]


def function_named(name: str) -> dict:
    found = [node for node in of_type("function") if node["name"] == name]
    assert len(found) == 1, name
    return found[0]


def test_the_flow_is_one_tab_called_tag_historian():
    assert one("tab")["label"] == "Tag Historian"
    tab = one("tab")["id"]
    for node in load():
        if node["type"] not in ("tab", "influxdb"):
            assert node["z"] == tab, node["id"]


def test_the_file_carries_no_key():
    for node in load():
        assert "credentials" not in node, node["id"]
        assert "token" not in node, node["id"]
        assert "password" not in node, node["id"]
    text = FLOW.read_text(encoding="utf-8")
    # The only thing that may follow "Token " is the variable the key is read into.
    assert set(re.findall(r"Token (.{8})", text)) == {"' + key,"}
    assert "Bearer" not in text


def test_route_b_reads_its_key_from_a_credential_environment_variable():
    # type "cred" is what keeps the value in Node-RED's credentials file and
    # out of the flow file and its exports. A "str" here would be a key in
    # every export of the flow.
    assert one("tab")["env"] == [{"name": "TAGHISTORIAN_API_KEY", "type": "cred"}]
    code = function_named("line protocol")["func"]
    assert "env.get('TAGHISTORIAN_API_KEY')" in code
    assert "'Authorization': 'Token ' + key" in code


def test_route_b_posts_line_protocol_in_milliseconds_and_no_other_authentication():
    request = one("http request")
    assert request["method"] == "POST"
    assert request["url"] == f"{API}/api/v2/write?precision=ms"
    # "bearer" would send the key as a JWT, which the API refuses with 401;
    # "basic" would send a second Authorization header's worth of nothing.
    assert request["authType"] == ""
    assert request["headers"] == []
    code = function_named("line protocol")["func"]
    assert "Date.now()" in code, "the timestamp is milliseconds, as precision=ms says"
    assert "' value=' + value + ' '" in code


def test_route_a_is_the_influxdb_node_in_2_0_mode_pointed_at_tag_historian():
    server = one("influxdb")
    assert server["influxdbVersion"] == "2.0"
    assert server["url"] == API
    assert server["rejectUnauthorized"] is True

    out = one("influxdb out")
    assert out["influxdb"] == server["id"]
    # The node's editor refuses an empty organisation or bucket; Tag Historian
    # ignores both, so any word does.
    assert out["org"] and out["bucket"]
    assert out["precisionV18FluxV20"] == "ms"
    # The name comes with each message, in msg.measurement.
    assert out["measurement"] == ""
    assert "return { measurement: name, payload: value };" in function_named("name and value")["func"]


def test_it_imports_without_the_plc_packages():
    assert {node["type"] for node in load()} == CORE_TYPES | INFLUX_TYPES


def test_every_wire_leads_to_a_node_in_the_flow():
    ids = {node["id"] for node in load()}
    assert len(ids) == len(load()), "node ids are unique"
    for node in load():
        for output in node.get("wires", []):
            for target in output:
                assert target in ids, f"{node['id']} -> {target}"
        if node["type"] == "catch":
            assert set(node["scope"]) <= ids


def test_nothing_is_sent_until_somebody_presses_a_button():
    injects = of_type("inject")
    assert len(injects) == 2
    for inject in injects:
        assert inject["repeat"] == ""
        assert inject["crontab"] == ""
        assert inject["once"] is False


def test_both_routes_name_a_tag_the_way_tag_historian_stores_it():
    # Letters, digits, . _ - and a letter first. Anything else becomes "_",
    # and a name that starts with something else gets a "t" in front: what the
    # API's own SanitizeTagName does, so the name a reader sees in Node-RED is
    # the tag they find in Tag Historian. (Stripping the leading characters,
    # as this flow once did, made "1temp" the tag "temp" here and "t1temp"
    # everywhere else.)
    for name in ("name and value", "line protocol"):
        code = function_named(name)["func"]
        assert ".replace(/[^A-Za-z0-9_.-]/g, '_')" in code, name
        assert "if (name && !/^[A-Za-z]/.test(name)) {" in code, name
        assert "name = 't' + name;" in code, name
        assert ".replace(/^[^A-Za-z]+/, '')" not in code, name
        assert "Number.isFinite(value)" in code, name


def test_a_reading_a_join_node_has_held_keeps_the_time_it_was_taken():
    # A join node in front of "line protocol" holds readings and sends them
    # together. Stamped when the request is made, sixty readings of one
    # variable collected over a minute would all carry the same millisecond.
    stamp = function_named("time of reading")
    assert "msg.time = Date.now();" in stamp["func"]
    assert stamp["wires"] == [[function_named("line protocol")["id"]]]

    code = function_named("line protocol")["func"]
    assert "Number.isFinite(reading.time)" in code
    assert "' value=' + value + ' ' + taken" in code
    assert "reading.time || now" not in code

    readme = " ".join(README.read_text(encoding="utf-8").split())
    join = readme[readme.index("many readings can go in one request") :]
    assert "*time of reading*" in join[:200]
    assert "`msg.time`" in join[:900]


def test_the_root_readme_lists_the_flow_as_a_bullet_of_its_own():
    # The collector's "Source not included" paragraph belongs to the collector:
    # the flow's source is the flow.
    readme = ROOT_README.read_text(encoding="utf-8")
    bullets = re.split(r"(?m)^- \*\*\[`", readme[readme.index("- **[`grafana/`]") :])
    by_name = {bullet.split("`", 1)[0]: bullet.split("\n\n", 1)[0] for bullet in bullets if bullet}
    assert "Source not included" in by_name["collector/"]
    assert "Source not included" not in by_name["node-red/"]
    assert "flow.json" in by_name["node-red/"]
    assert "Node-RED flow are files to import" in " ".join(readme.split())


def test_the_plc_helpers_are_wired_to_route_a():
    target = function_named("name and value")["id"]
    for name in ("from s7 in (All variables)", "from Modbus-Read", "from OpcUa-Client"):
        assert function_named(name)["wires"] == [[target]], name


def test_the_readme_names_what_the_reader_will_find_in_the_flow():
    readme = README.read_text(encoding="utf-8")
    for name in (
        "One demo reading",
        "name and value",
        "line protocol",
        "from s7 in (All variables)",
        "from Modbus-Read",
        "from OpcUa-Client",
        "A write was refused",
        "time of reading",
        "TAGHISTORIAN_API_KEY",
        "nodered.demo.temperature",
    ):
        assert name in readme, name
    assert "nodered.demo.temperature" in FLOW.read_text(encoding="utf-8")
