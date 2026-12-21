"""Behavioural tests for individual tools: happy paths and, more importantly,
that a client-side failure turns into a clean tool-level error rather than
an exception escaping the server process.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from taghistorian import (
    Alert,
    AlertRule,
    BatchWriteResult,
    Measurement,
    ReadResult,
    Tag,
    TagHistorianAPIError,
    TagHistorianConnectionError,
    TagHistorianRateLimitError,
    TagHistorianUnavailableError,
    TagListResult,
    WriteResult,
)
from taghistorian.client import _MAX_BATCH_SIZE as CLIENT_MAX_BATCH_SIZE

from taghistorian_mcp.server import build_server

from .conftest import call_tool, make_config

UTC = timezone.utc


# -- read tools happy paths -------------------------------------------------


async def test_read_last_value_formats_the_measurement(mock_client):
    mock_client.read_last.return_value = Measurement(
        timestamp=datetime(2026, 8, 14, 9, 0, tzinfo=UTC),
        value=84.2,
        status="Good",
        storage_tier="Hot",
    )
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "read_last_value", {"tag_name": "boiler.temperature"})

    assert result.isError is False
    text = result.content[0].text
    assert "boiler.temperature" in text
    assert "84.2" in text
    mock_client.read_last.assert_called_once_with("boiler.temperature")


async def test_read_measurements_parses_from_and_to_into_datetimes(mock_client):
    mock_client.read.return_value = ReadResult(
        customer_id="c1",
        tag_name="boiler.temperature",
        from_=datetime(2026, 8, 14, 0, 0, tzinfo=UTC),
        to=datetime(2026, 8, 14, 12, 0, tzinfo=UTC),
        count=0,
        measurements=[],
    )
    mcp = build_server(mock_client, make_config())

    result = await call_tool(
        mcp,
        "read_measurements",
        {
            "tag_name": "boiler.temperature",
            "from_": "2026-08-14T00:00:00Z",
            "to": "2026-08-14T12:00:00Z",
        },
    )

    assert result.isError is False
    _, kwargs = mock_client.read.call_args
    assert kwargs["from_"] == datetime(2026, 8, 14, 0, 0, tzinfo=UTC)
    assert kwargs["to"] == datetime(2026, 8, 14, 12, 0, tzinfo=UTC)


async def test_read_measurements_bad_timestamp_is_a_clean_tool_error_not_a_crash(mock_client):
    mcp = build_server(mock_client, make_config())

    result = await call_tool(
        mcp, "read_measurements", {"tag_name": "t", "from_": "not-a-timestamp"}
    )

    assert result.isError is True
    assert "not-a-timestamp" in result.content[0].text
    # The client was never reached - this fails during argument parsing.
    mock_client.read.assert_not_called()


async def test_list_tags_formats_results(mock_client):
    mock_client.list_tags.return_value = TagListResult(
        total_count=1,
        skip=0,
        take=100,
        tags=[
            Tag(
                tag_name="boiler.temperature",
                description="",
                units="C",
                tag_type="Analog",
                enable_compression=True,
                compression_deadband=0.5,
                total_measurements=100,
                compressed_measurements=10,
                compression_ratio=0.9,
                last_value=84.2,
                last_status="Good",
                last_stored_timestamp=datetime(2026, 8, 14, 9, 0, tzinfo=UTC),
            )
        ],
    )
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "list_tags", {"search": "boiler"})

    assert result.isError is False
    assert "boiler.temperature" in result.content[0].text
    mock_client.list_tags.assert_called_once_with(
        skip=0, take=100, search="boiler", site=None, area=None, equipment=None
    )


async def test_list_active_alerts_formats_results(mock_client):
    mock_client.list_active_alerts.return_value = [
        Alert(
            alert_id="a1",
            rule_id="r1",
            customer_id="c1",
            tag_name="boiler.temperature",
            rule_name="Boiler overtemp",
            message="boiler.temperature exceeded 90",
            value=94.5,
            threshold=90.0,
            severity="Critical",
            state="Triggered",
            triggered_at=datetime(2026, 8, 14, 9, 0, tzinfo=UTC),
        )
    ]
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "list_active_alerts", {})

    assert result.isError is False
    text = result.content[0].text
    assert "Critical" in text
    assert "boiler.temperature" in text


async def test_list_alert_rules_formats_results_without_leaking_a_secret(mock_client):
    mock_client.list_alert_rules.return_value = [
        AlertRule(
            rule_id="r1",
            customer_id="c1",
            tag_name="boiler.temperature",
            name="Boiler overtemp",
            condition="AboveThreshold",
            threshold=90.0,
            has_webhook_secret=True,
            is_enabled=True,
            cooldown_seconds=300,
            severity="Critical",
            created_at=datetime(2026, 6, 1, tzinfo=UTC),
        )
    ]
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "list_alert_rules", {})

    text = result.content[0].text
    assert "Boiler overtemp" in text
    assert "signed" in text  # has_webhook_secret rendered, not a secret value


# -- error handling: every client exception type becomes a clean tool error --


async def test_api_error_404_surfaces_as_clean_tool_error(mock_client):
    mock_client.read_last.side_effect = TagHistorianAPIError("Tag not found", 404)
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "read_last_value", {"tag_name": "does.not.exist"})

    assert result.isError is True
    text = result.content[0].text
    assert "404" in text
    assert "Tag not found" in text


async def test_403_from_a_read_scoped_key_surfaces_as_clean_tool_error(mock_client):
    mock_client.list_active_alerts.side_effect = TagHistorianAPIError("Forbidden", 403)
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "list_active_alerts", {})

    assert result.isError is True
    assert "403" in result.content[0].text


async def test_rate_limit_error_surfaces_retry_after_in_the_message(mock_client):
    mock_client.read.side_effect = TagHistorianRateLimitError(
        "Rate limit exceeded", 429, retry_after=7.0, attempts=4
    )
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "read_measurements", {"tag_name": "t"})

    assert result.isError is True
    text = result.content[0].text
    assert "7" in text
    assert "4 attempt" in text
    assert "rate-limiting this account" in text
    assert "temporarily unavailable" not in text


async def test_unavailable_503_is_not_called_a_rate_limit_or_a_bad_key(mock_client):
    mock_client.read.side_effect = TagHistorianUnavailableError(
        "Tag Historian is temporarily unavailable",
        503,
        retry_after=40.0,
        attempts=8,
        reason="sign_in_unavailable",
        waited=280.0,
    )
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "read_measurements", {"tag_name": "t"})

    assert result.isError is True
    text = result.content[0].text
    assert "temporarily unavailable" in text
    assert "not a rate limit" in text
    assert "says nothing about the key" in text
    assert "rate-limiting" not in text
    assert "8 attempt" in text


async def test_connection_error_surfaces_as_clean_tool_error_not_a_crash(mock_client):
    mock_client.read_last.side_effect = TagHistorianConnectionError(
        "Could not reach api.taghistorian.com", attempts=3
    )
    mcp = build_server(mock_client, make_config())

    result = await call_tool(mcp, "read_last_value", {"tag_name": "t"})

    assert result.isError is True
    assert "Could not reach" in result.content[0].text


# -- write tools (only meaningful with the gate on) --------------------------


async def test_write_measurement_happy_path(mock_client):
    mock_client.write.return_value = WriteResult(
        success=True,
        was_compressed=False,
        storage_tier="Hot",
        message="Measurement stored successfully",
        timestamp=datetime(2026, 8, 14, 9, 0, tzinfo=UTC),
        compression_ratio=1.0,
    )
    mcp = build_server(mock_client, make_config(enable_write=True))

    result = await call_tool(
        mcp, "write_measurement", {"tag_name": "boiler.temperature", "value": 84.2, "units": "C"}
    )

    assert result.isError is False
    mock_client.write.assert_called_once()
    args, kwargs = mock_client.write.call_args
    assert args[0] == "boiler.temperature"
    assert args[1] == 84.2
    assert kwargs["units"] == "C"


async def test_write_batch_measurements_over_cap_surfaces_clients_value_error_cleanly(mock_client):
    # The real 5000-item cap lives in TagHistorianClient.write_batch itself
    # (see _MAX_BATCH_SIZE in client.py, and python-client/'s own test for
    # the real over-limit behaviour) - this test only proves the MCP layer
    # does not duplicate that check and does not let the client's ValueError
    # escape as an unhandled exception.
    mock_client.write_batch.side_effect = ValueError(
        "write_batch received 5001 measurements, but the server accepts at most 5000 per call."
    )
    mcp = build_server(mock_client, make_config(enable_write=True))

    result = await call_tool(
        mcp,
        "write_batch_measurements",
        {"measurements": [{"tag_name": "t", "value": 1.0}, {"tag_name": "t", "value": 2.0}]},
    )

    assert result.isError is True
    assert "5000" in result.content[0].text


async def test_write_batch_cap_the_llm_is_told_is_the_one_the_client_enforces(mock_client):
    # server._MAX_BATCH_SIZE only feeds the text an LLM reads before it builds
    # a call; TagHistorianClient.write_batch is what enforces the cap. If the
    # two drift apart, the LLM either splits batches for no reason or builds
    # ones that are refused - so both texts are checked against the client.
    mcp = build_server(mock_client, make_config(enable_write=True))
    tools = {t.name: t for t in await mcp.list_tools()}
    tool = tools["write_batch_measurements"]

    parameter = tool.inputSchema["properties"]["measurements"]["description"]
    assert f"Up to {CLIENT_MAX_BATCH_SIZE} measurements" in parameter
    assert f"More than {CLIENT_MAX_BATCH_SIZE} measurements" in (tool.description or "")


async def test_write_batch_says_how_many_were_refused_and_why(mock_client):
    def row(success, message=""):
        return WriteResult(
            success=success,
            was_compressed=False,
            storage_tier="Hot" if success else "Refused",
            message=message,
            timestamp=datetime(2026, 12, 22, 10, 0, tzinfo=UTC),
            compression_ratio=0.0,
        )

    mock_client.write_batch.return_value = BatchWriteResult(
        total_count=2,
        stored_count=1,
        compressed_count=0,
        processing_time_ms=3,
        results=[row(True), row(False, "The timestamp is 60 minutes ahead of the server's clock")],
        refused_count=1,
    )
    mcp = build_server(mock_client, make_config(enable_write=True))

    result = await call_tool(
        mcp,
        "write_batch_measurements",
        {"measurements": [{"tag_name": "t", "value": 1.0}, {"tag_name": "t", "value": 2.0}]},
    )

    text = result.content[0].text
    assert "1/2 stored" in text
    assert "1 NOT stored" in text
    assert "60 minutes ahead" in text


async def test_write_batch_does_not_promise_all_or_nothing(mock_client):
    # Since Tag Historian 1.0.116 one row can be refused and the rest stored.
    mcp = build_server(mock_client, make_config(enable_write=True))
    tool = {t.name: t for t in await mcp.list_tools()}["write_batch_measurements"]
    told = (tool.description or "") + str(tool.inputSchema)
    assert "atomic" not in told
    assert "refused on" in told


async def test_create_tag_happy_path(mock_client):
    mock_client.create_tag.return_value = Tag(
        tag_name="boiler.temperature",
        description="Boiler outlet temperature",
        units="C",
        tag_type="Analog",
        enable_compression=True,
        compression_deadband=0.005,
        total_measurements=0,
        compressed_measurements=0,
        compression_ratio=0.0,
    )
    mcp = build_server(mock_client, make_config(enable_write=True))

    result = await call_tool(
        mcp,
        "create_tag",
        {"tag_name": "boiler.temperature", "units": "C", "tag_type": "Analog"},
    )

    assert result.isError is False
    assert "boiler.temperature" in result.content[0].text
    mock_client.create_tag.assert_called_once()


async def test_create_tag_accepts_a_meter_and_says_what_one_is(mock_client):
    # Tag Historian 1.0.55 has meters (TagType.Counter). The Literal is what
    # the schema offers an LLM, and the description what it reads.
    mock_client.create_tag.return_value = Tag(
        tag_name="sensor.energy",
        description="",
        units="kWh",
        tag_type="Counter",
        enable_compression=True,
        compression_deadband=0.001,
        total_measurements=0,
        compressed_measurements=0,
        compression_ratio=0.0,
    )
    mcp = build_server(mock_client, make_config(enable_write=True))
    tools = {t.name: t for t in await mcp.list_tools()}

    schema = tools["create_tag"].inputSchema["properties"]["tag_type"]
    assert "Counter" in json.dumps(schema)
    assert "meter" in json.dumps(schema)

    result = await call_tool(
        mcp,
        "create_tag",
        {"tag_name": "sensor.energy", "units": "kWh", "tag_type": "Counter"},
    )

    assert result.isError is False
    assert mock_client.create_tag.call_args.kwargs["tag_type"] == "Counter"


async def test_create_tag_tells_the_llm_the_deadband_is_a_fraction_not_a_width(mock_client):
    # The API reads compressionDeadband as a fraction of the last stored value
    # and refuses one outside 0..1 since 1.0.48. The parameter used to be
    # described as a "width": an LLM then sent 2 for two degrees (refused) or
    # 0.5 for half a degree (accepted as 50%, and the tag stored almost
    # nothing from then on). The description is all the LLM reads.
    mcp = build_server(mock_client, make_config(enable_write=True))
    tools = {t.name: t for t in await mcp.list_tools()}

    text = tools["create_tag"].inputSchema["properties"]["compression_deadband"]["description"]

    assert "fraction of the last stored value" in text
    assert "from 0 to 1" in text
    assert "width" not in text.lower()
