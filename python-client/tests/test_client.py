"""Tests for TagHistorianClient, HTTP mocked with the `responses` library.

Each test is written to prove something about THIS client's behaviour -
request shape, retry/backoff decisions, caching, exception mapping - not
merely that `responses` intercepts a call.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
import responses

from taghistorian import (
    MeasurementInput,
    RetryConfig,
    TagHistorianAPIError,
    TagHistorianClient,
    TagHistorianRateLimitError,
    TagHistorianUnavailableError,
)
from taghistorian._time import serialize_timestamp

from .conftest import BASE_URL

MEASUREMENTS_URL = f"{BASE_URL}/api/measurements"
BATCH_URL = f"{BASE_URL}/api/measurements/batch"
ME_URL = f"{BASE_URL}/api/customers/me"
ACTIVE_ALERTS_URL = f"{BASE_URL}/api/alerts/active"
ALERT_RULES_URL = f"{BASE_URL}/api/alerts/rules"

CUSTOMER_ID = "11111111-1111-1111-1111-111111111111"


def _write_response_body(**overrides) -> dict:
    body = {
        "success": True,
        "wasCompressed": False,
        "storageTier": "Hot",
        "message": "Measurement stored successfully",
        "timestamp": "2026-01-01T00:00:00Z",
        "compressionRatio": 1.0,
    }
    body.update(overrides)
    return body


# -- single write ---------------------------------------------------------


@responses.activate
def test_write_single_success_sends_expected_body_and_parses_response(make_client):
    responses.add(responses.POST, MEASUREMENTS_URL, json=_write_response_body(), status=200)

    client = make_client()
    result = client.write("boiler.temperature", 84.2, units="C")

    assert result.success is True
    assert result.was_compressed is False
    assert result.storage_tier == "Hot"

    sent = json.loads(responses.calls[0].request.body)
    assert sent == {"tagName": "boiler.temperature", "value": 84.2, "units": "C"}
    # No timestamp key at all when none was given - the server's own "absent
    # means now" behaviour (MeasurementsController.TryCreateMeasurement)
    # should not be second-guessed by the client inventing a timestamp.
    assert "timestamp" not in sent

    assert responses.calls[0].request.headers["X-Api-Key"] == "test-key"


@responses.activate
def test_write_includes_serialized_timestamp_when_given(make_client):
    responses.add(responses.POST, MEASUREMENTS_URL, json=_write_response_body(), status=200)

    client = make_client()
    ts = datetime(2026, 3, 1, 8, 30, tzinfo=timezone.utc)
    client.write("t", 1.0, timestamp=ts)

    sent = json.loads(responses.calls[0].request.body)
    assert sent["timestamp"] == "2026-03-01T08:30:00+00:00".replace("+00:00", "Z")


# -- batch: over-limit raises before any network call ----------------------


def test_batch_over_5000_raises_value_error_before_any_network_call(make_client):
    # No responses.add() at all: if the client tried to make an HTTP call
    # in this block, `responses` (via the decorator on other tests) would
    # normally intercept it, but here we deliberately do NOT activate
    # `responses` - a stray real network call would then hang/fail loudly
    # rather than being silently swallowed by a mock, which is exactly the
    # guarantee this test needs: no request is attempted at all.
    client = make_client()
    too_many = [MeasurementInput(tag_name="t", value=float(i)) for i in range(5001)]

    with pytest.raises(ValueError, match="5000"):
        client.write_batch(too_many)


@responses.activate
def test_batch_at_exactly_5000_is_sent_in_one_call(make_client):
    responses.add(
        responses.POST,
        BATCH_URL,
        json={
            "totalCount": 5000,
            "storedCount": 5000,
            "compressedCount": 0,
            "processingTimeMs": 12,
            "results": [],
        },
        status=200,
    )

    client = make_client()
    exactly_5000 = [MeasurementInput(tag_name="t", value=float(i)) for i in range(5000)]
    result = client.write_batch(exactly_5000)

    assert result.total_count == 5000
    assert len(responses.calls) == 1
    sent = json.loads(responses.calls[0].request.body)
    assert len(sent["measurements"]) == 5000


@responses.activate
def test_a_batch_with_a_reading_ahead_of_the_clock_says_which_and_why(make_client):
    # MeasurementsController.PostMeasurementBatch since Tag Historian 1.0.116:
    # a 200, the row refused in its own place, the others stored.
    why = "The timestamp 2026-12-22T11:00:00Z is 60 minutes ahead of the server's clock"
    stored = {
        "success": True,
        "wasCompressed": False,
        "storageTier": "Hot",
        "timestamp": "2026-12-22T10:00:00Z",
    }
    refused = {
        "success": False,
        "wasCompressed": False,
        "storageTier": "Refused",
        "code": "measurement.timestamp_ahead",
        "message": why,
        "timestamp": "2026-12-22T11:00:00Z",
    }
    responses.add(
        responses.POST,
        BATCH_URL,
        json={
            "totalCount": 2,
            "storedCount": 1,
            "compressedCount": 0,
            "refusedCount": 1,
            "processingTimeMs": 3,
            "results": [stored, refused],
        },
        status=200,
    )

    rows = [MeasurementInput(tag_name="t", value=1.0), MeasurementInput(tag_name="t", value=2.0)]
    result = make_client().write_batch(rows)

    assert (result.stored_count, result.refused_count) == (1, 1)
    assert [r.success for r in result.results] == [True, False]
    assert [r.code for r in result.results] == ["", "measurement.timestamp_ahead"]
    assert result.results[1].message == why
    assert len(responses.calls) == 1


@responses.activate
def test_a_batch_answer_from_before_1_0_116_refused_none(make_client):
    responses.add(
        responses.POST,
        BATCH_URL,
        json={"totalCount": 1, "storedCount": 1, "compressedCount": 0, "processingTimeMs": 1},
        status=200,
    )
    result = make_client().write_batch([MeasurementInput(tag_name="t", value=1.0)])
    assert result.refused_count == 0


@responses.activate
def test_batch_over_1000_refused_by_a_pre_1_0_35_server_raises_api_error_without_retry(
    make_client, sleeps
):
    # What the docstring promises for a server that still has the old 1000
    # cap: the client sends the batch (it is within today's 5000), the server
    # refuses it whole with its own 400, and that surfaces as an API error on
    # the first answer - not a ValueError, and not a retry loop.
    responses.add(
        responses.POST,
        BATCH_URL,
        json={"error": "Batch size exceeds maximum of 1000 measurements"},
        status=400,
    )

    client = make_client(max_retries=3)
    batch = [MeasurementInput(tag_name="t", value=float(i)) for i in range(1001)]

    with pytest.raises(TagHistorianAPIError) as excinfo:
        client.write_batch(batch)

    assert excinfo.value.status_code == 400
    assert "maximum of 1000" in excinfo.value.message
    assert len(responses.calls) == 1
    assert sleeps == []


# -- 429 retry honours Retry-After -----------------------------------------


@responses.activate
def test_429_retry_honours_retry_after_header(make_client, sleeps):
    responses.add(
        responses.POST,
        MEASUREMENTS_URL,
        json={"error": "Rate limit exceeded. Please try again later.", "retryAfterSeconds": "7"},
        status=429,
        headers={"Retry-After": "7"},
    )
    responses.add(responses.POST, MEASUREMENTS_URL, json=_write_response_body(), status=200)

    client = make_client(max_retries=3)
    result = client.write("t", 1.0)

    assert result.success is True
    assert len(responses.calls) == 2
    # The client must wait exactly what the server said, not its own
    # backoff schedule (which would be 1.0s for attempt 1) - this is the
    # whole point of honouring Retry-After.
    assert sleeps == [7.0]


@responses.activate
def test_429_retries_exhausted_raises_rate_limit_error_with_details(make_client, sleeps):
    # max_retries=2 => 3 total attempts, all refused. A 429 is still counted
    # by max_retries, as it always was.
    responses.add(
        responses.POST,
        MEASUREMENTS_URL,
        json={"error": "Rate limit exceeded. Please try again later.", "retryAfterSeconds": "3"},
        status=429,
        headers={"Retry-After": "3"},
    )

    client = make_client(max_retries=2)

    with pytest.raises(TagHistorianRateLimitError) as excinfo:
        client.write("t", 1.0)

    assert excinfo.value.status_code == 429
    assert excinfo.value.attempts == 3
    assert excinfo.value.retry_after == 3.0
    assert len(responses.calls) == 3
    assert sleeps == [3.0, 3.0]


# -- 503: temporarily unavailable, not a rate limit --------------------------

# The API's answer when it could not CHECK a key (a moment's trouble on its
# side): a 401 is only ever a key that was checked and refused.
_SIGN_IN_UNAVAILABLE = {
    "error": "Service Unavailable",
    "message": "Your sign-in could not be checked just now. This is on our side and says "
    "nothing about your API key or session - send the same request again in a moment.",
    "traceId": "0HN-test",
    "reason": "sign_in_unavailable",
    "retryAfterSeconds": 40,
}


@responses.activate
def test_503_sign_in_unavailable_is_ridden_out_past_max_retries(make_client, sleeps):
    """A sign-in outage of a few Retry-Afters passes inside one call.

    Four 503s at 40 s is 160 s of waiting - past the two retries a 429 would
    get here, inside the 503's budget of seconds.
    """
    for _ in range(4):
        responses.add(
            responses.GET,
            ACTIVE_ALERTS_URL,
            json=_SIGN_IN_UNAVAILABLE,
            status=503,
            headers={"Retry-After": "40"},
        )
    responses.add(responses.GET, ACTIVE_ALERTS_URL, json=[], status=200)

    client = make_client(max_retries=2)

    assert client.list_active_alerts() == []
    assert len(responses.calls) == 5
    assert sleeps == [40.0, 40.0, 40.0, 40.0]


@responses.activate
def test_503_gives_up_at_the_budget_and_says_unavailable_not_rate_limit(make_client, sleeps):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json=_SIGN_IN_UNAVAILABLE,
        status=503,
        headers={"Retry-After": "40"},
    )

    client = make_client()  # the default budget: 300 s of waiting

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    err = excinfo.value
    # Seven waits of 40 s fit in 300; an eighth would end at 320, so it is
    # not started - the call is bounded by the budget, not the outage.
    assert sleeps == [40.0] * 7
    assert err.attempts == 8
    assert err.waited == 280.0
    assert err.retry_after == 40.0
    assert err.reason == "sign_in_unavailable"
    assert err.status_code == 503
    assert not isinstance(err, TagHistorianRateLimitError)
    assert isinstance(err, TagHistorianAPIError)
    text = str(err)
    assert "temporarily unavailable" in text
    assert "could not check the API key" in text
    assert "not a rate limit" in text
    # The server's own sentence, not its title.
    assert "Your sign-in could not be checked just now" in text


@responses.activate
def test_503_waits_that_land_exactly_on_the_budget_are_all_made(make_client, sleeps):
    """'No more than unavailable_budget' includes the budget itself."""
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json=_SIGN_IN_UNAVAILABLE,
        status=503,
        headers={"Retry-After": "40"},
    )

    client = make_client(unavailable_budget=120)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    # 40 + 40 + 40 is exactly 120, so the third wait is made; a fourth would
    # end at 160 and is not started.
    assert sleeps == [40.0] * 3
    assert excinfo.value.attempts == 4
    assert excinfo.value.waited == 120.0


@responses.activate
def test_503_whose_one_retry_after_is_past_the_budget_raises_at_once(make_client, sleeps):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json=_SIGN_IN_UNAVAILABLE,
        status=503,
        headers={"Retry-After": "40"},
    )

    client = make_client(unavailable_budget=30)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    assert sleeps == []
    assert len(responses.calls) == 1
    assert excinfo.value.attempts == 1
    assert excinfo.value.waited == 0
    assert excinfo.value.retry_after == 40.0


@pytest.mark.parametrize(
    ("reason", "in_words"),
    [
        ("buffer_saturated", "write buffer was full"),
        ("wal_unavailable", "could not store writes safely"),
        ("shutting_down", "was restarting"),
    ],
)
@responses.activate
def test_503_from_the_write_endpoints_is_unavailable_too(make_client, sleeps, reason, in_words):
    responses.add(
        responses.POST,
        MEASUREMENTS_URL,
        json={"error": "ingest_unavailable", "reason": reason, "retryAfterSeconds": 3},
        status=503,
        headers={"Retry-After": "3"},
    )

    client = make_client(unavailable_budget=10)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.write("t", 1.0)

    assert sleeps == [3.0, 3.0, 3.0]
    assert excinfo.value.attempts == 4
    assert excinfo.value.reason == reason
    text = str(excinfo.value)
    assert "temporarily unavailable" in text
    # Not the key's problem, so the key is not mentioned.
    assert "API key" not in text
    # The write endpoints' body has a code and no sentence: the code is not
    # quoted as if the server had said it, the reason is put in words.
    assert "ingest_unavailable" not in text
    assert "It said" not in text
    assert in_words in text
    assert "not a rate limit" in text


@responses.activate
def test_503_whose_error_is_a_sentence_quotes_it(make_client, sleeps):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json={"error": "Down for maintenance until 03:00 UTC."},
        status=503,
        headers={"Retry-After": "5"},
    )

    client = make_client(unavailable_budget=4)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    assert "It said: Down for maintenance until 03:00 UTC." in str(excinfo.value)


@pytest.mark.parametrize(
    "body",
    [
        {"body": "<html><body><h1>503 Service Unavailable</h1></body></html>"},
        {"body": "upstream connect error"},
        {"json": ["not", "an", "object"]},
    ],
    ids=["html", "text", "json-list"],
)
@responses.activate
def test_503_whose_body_is_not_tag_historians_still_says_unavailable(make_client, sleeps, body):
    responses.add(
        responses.GET, ACTIVE_ALERTS_URL, status=503, headers={"Retry-After": "2"}, **body
    )

    client = make_client(unavailable_budget=3)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    err = excinfo.value
    assert sleeps == [2.0]
    assert err.reason is None
    assert str(err) == (
        "[503] Tag Historian is temporarily unavailable; gave up after 2 attempt(s) and 2s of waiting"
    )


@responses.activate
def test_503_without_retry_after_backs_off_within_the_budget(make_client, sleeps):
    responses.add(
        responses.GET, ACTIVE_ALERTS_URL, json={"error": "Service Unavailable"}, status=503
    )

    client = make_client(unavailable_budget=100)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    # 1, 2, 4, 8, 16, 30, 30 = 91; the next 30 would pass 100.
    assert sleeps == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0]
    assert excinfo.value.retry_after is None
    assert excinfo.value.reason is None
    # A title alone is not a sentence to quote.
    assert "It said" not in str(excinfo.value)


@responses.activate
def test_503_with_retry_after_zero_still_ends_at_the_budget(make_client, sleeps):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json={"error": "Service Unavailable"},
        status=503,
        headers={"Retry-After": "0"},
    )

    client = make_client(unavailable_budget=20)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    # A Retry-After under a second backs off as a missing one does - not a
    # request a second for the whole budget - and still spends the budget.
    # 1, 2, 4, 8 = 15; the next 16 would pass 20.
    assert sleeps == [1.0, 2.0, 4.0, 8.0]
    assert excinfo.value.attempts == 5
    assert excinfo.value.waited == 15.0


@responses.activate
def test_503_with_retry_after_zero_and_no_backoff_still_ends_at_the_budget(make_client, sleeps):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json={"error": "Service Unavailable"},
        status=503,
        headers={"Retry-After": "0"},
    )

    client = make_client(backoff_base=0.0, unavailable_budget=5)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    # A wait is never under a second, so a 0 still spends the budget.
    assert sleeps == [1.0] * 5
    assert excinfo.value.attempts == 6
    assert excinfo.value.waited == 5.0


@pytest.mark.parametrize("attempt", [1, 63, 1025, 5000])
def test_the_backoff_never_overflows_however_many_retries_a_budget_allows(attempt):
    """A 2000 s budget at the one-second floor reaches retry number 1025, where
    2 ** 1024 no longer converts to a float: it must still be a wait."""
    assert RetryConfig(backoff_base=0.0).backoff_delay(attempt) == 0.0
    expected = 1.0 if attempt == 1 else 30.0
    assert RetryConfig().backoff_delay(attempt) == expected


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        # Tag Historian's own shortest ask, a second, is honoured exactly.
        ("1", [1.0, 1.0, 1.0, 1.0, 1.0]),
        # Under a second is a proxy's, read as no header: the backoff applies.
        ("0.5", [1.0, 2.0]),
    ],
)
@responses.activate
def test_a_retry_after_of_one_second_is_honoured_and_under_one_backs_off(
    make_client, sleeps, header, expected
):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json={"error": "Service Unavailable"},
        status=503,
        headers={"Retry-After": header},
    )

    client = make_client(unavailable_budget=5)

    with pytest.raises(TagHistorianUnavailableError):
        client.list_active_alerts()

    assert sleeps == expected


@responses.activate
def test_503_with_no_backoff_and_no_retry_after_still_ends_at_the_budget(make_client, sleeps):
    responses.add(
        responses.GET, ACTIVE_ALERTS_URL, json={"error": "Service Unavailable"}, status=503
    )

    client = make_client(backoff_base=0.0, unavailable_budget=5)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    assert sleeps == [1.0] * 5
    assert excinfo.value.attempts == 6


@pytest.mark.parametrize("value", ["-5", "nan", "inf"])
@pytest.mark.parametrize("status_code", [429, 503])
@responses.activate
def test_a_retry_after_nobody_can_wait_for_is_treated_as_missing(
    make_client, sleeps, status_code, value
):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json={"error": "Service Unavailable"},
        status=status_code,
        headers={"Retry-After": value},
    )
    responses.add(responses.GET, ACTIVE_ALERTS_URL, json=[], status=200)

    client = make_client()

    assert client.list_active_alerts() == []
    # The backoff instead (backoff_base 1.0), not a sleep that raises or never ends.
    assert sleeps == [1.0]


@responses.activate
def test_503s_do_not_spend_the_retries_of_a_429_that_follows(make_client, sleeps):
    for _ in range(3):
        responses.add(
            responses.GET,
            ACTIVE_ALERTS_URL,
            json=_SIGN_IN_UNAVAILABLE,
            status=503,
            headers={"Retry-After": "30"},
        )
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json={"error": "Rate limit exceeded"},
        status=429,
        headers={"Retry-After": "5"},
    )
    responses.add(responses.GET, ACTIVE_ALERTS_URL, json=[], status=200)

    client = make_client(max_retries=1)

    assert client.list_active_alerts() == []
    assert sleeps == [30.0, 30.0, 30.0, 5.0]


@responses.activate
def test_max_retries_zero_raises_a_503_at_once(sleeps):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json=_SIGN_IN_UNAVAILABLE,
        status=503,
        headers={"Retry-After": "40"},
    )

    retry = RetryConfig(max_retries=0, sleep=sleeps.append)
    client = TagHistorianClient(api_key="test-key", base_url=BASE_URL, retry=retry)

    with pytest.raises(TagHistorianUnavailableError) as excinfo:
        client.list_active_alerts()

    assert excinfo.value.attempts == 1
    assert excinfo.value.waited == 0
    assert sleeps == []


# -- non-retryable errors ---------------------------------------------------


@pytest.mark.parametrize("status_code", [400, 401, 403, 404])
@responses.activate
def test_client_errors_raise_immediately_without_retry(make_client, sleeps, status_code):
    responses.add(
        responses.POST,
        MEASUREMENTS_URL,
        json={"error": f"failure for {status_code}"},
        status=status_code,
    )

    client = make_client(max_retries=3)

    with pytest.raises(TagHistorianAPIError) as excinfo:
        client.write("t", 1.0)

    assert excinfo.value.status_code == status_code
    assert excinfo.value.message == f"failure for {status_code}"
    # Exactly one call: a retry loop that ignored the "never retry 4xx"
    # rule would have made up to 4.
    assert len(responses.calls) == 1
    assert sleeps == []


@responses.activate
def test_400_with_violations_surfaces_them_on_the_exception(make_client):
    responses.add(
        responses.POST,
        MEASUREMENTS_URL,
        json={
            "error": "Invalid tag name",
            "violations": ["must not contain spaces", "must not start with a digit"],
        },
        status=400,
    )

    client = make_client()
    with pytest.raises(TagHistorianAPIError) as excinfo:
        client.write("1 bad tag", 1.0)

    assert excinfo.value.violations == ["must not contain spaces", "must not start with a digit"]


@responses.activate
def test_create_tag_sends_a_meter_as_counter_and_documents_it(make_client):
    # Tag Historian 1.0.55 has meters: TagType.Counter. The client sends the
    # type as given; its documentation is where a caller learns the name.
    doc = TagHistorianClient.create_tag.__doc__ or ""
    assert '``"Counter"``' in doc
    assert "meter" in doc

    responses.add(
        responses.POST,
        f"{BASE_URL}/api/tags",
        json={
            "tagName": "sensor.energy",
            "description": "",
            "units": "kWh",
            "tagType": "Counter",
            "enableCompression": True,
            "compressionDeadband": 0.001,
            "totalMeasurements": 0,
            "compressedMeasurements": 0,
            "compressionRatio": 0.0,
        },
        status=201,
    )

    tag = make_client().create_tag("sensor.energy", units="kWh", tag_type="Counter")

    assert json.loads(responses.calls[0].request.body)["tagType"] == "Counter"
    assert tag.tag_type == "Counter"


@responses.activate
def test_create_tag_documents_the_deadband_as_the_fraction_the_server_holds_it_to(make_client):
    # Since Tag Historian 1.0.48, POST /api/tags refuses a compressionDeadband
    # outside 0..1: it is a fraction of the last stored value, not a distance
    # in the tag's unit. The parameter's documentation is where a caller
    # learns that before the 400, so it is held here; the client itself sends
    # the number as given and lets the server say what is wrong with it.
    doc = TagHistorianClient.create_tag.__doc__ or ""
    assert "fraction of the last stored value" in doc
    assert "from 0 to 1" in doc

    responses.add(
        responses.POST,
        f"{BASE_URL}/api/tags",
        json={"error": "compressionDeadband must be from 0 to 1 (received 2)."},
        status=400,
    )

    client = make_client()
    with pytest.raises(TagHistorianAPIError) as excinfo:
        client.create_tag("boiler.temperature", compression_deadband=2)

    assert excinfo.value.status_code == 400
    assert json.loads(responses.calls[0].request.body)["compressionDeadband"] == 2


# -- customerId cached across reads -----------------------------------------


@responses.activate
def test_customer_id_fetched_once_and_reused_across_reads(make_client):
    responses.add(
        responses.GET, ME_URL, json={"customerId": CUSTOMER_ID, "name": "Acme"}, status=200
    )
    responses.add(
        responses.GET,
        f"{BASE_URL}/api/measurements/{CUSTOMER_ID}/temp/last",
        json={
            "timestamp": "2026-01-01T00:00:00Z",
            "value": 1.0,
            "status": "Good",
            "storageTier": "Hot",
        },
        status=200,
    )
    responses.add(
        responses.GET,
        f"{BASE_URL}/api/measurements/{CUSTOMER_ID}/temp",
        json={
            "customerId": CUSTOMER_ID,
            "tagName": "temp",
            "from": "2026-01-01T00:00:00Z",
            "to": "2026-01-02T00:00:00Z",
            "count": 0,
            "measurements": [],
        },
        status=200,
    )

    client = make_client()
    client.read_last("temp")
    client.read("temp")
    client.read_last("temp")

    me_calls = [c for c in responses.calls if c.request.url == ME_URL]
    assert len(me_calls) == 1, "GET /api/customers/me must be called exactly once, not per read"


# -- interpolation echoes what the server actually did -----------------------


@responses.activate
def test_read_aggregated_reports_actual_interpolation_not_requested_one(make_client):
    responses.add(responses.GET, ME_URL, json={"customerId": CUSTOMER_ID}, status=200)
    responses.add(
        responses.GET,
        f"{BASE_URL}/api/measurements/{CUSTOMER_ID}/temp/aggregated",
        json={
            "customerId": CUSTOMER_ID,
            "tagName": "temp",
            "from": "2020-01-01T00:00:00Z",
            "to": "2026-01-01T00:00:00Z",
            "interval": "1h",
            "aggregationType": "Average",
            # The archive path always answers "None" regardless of what was
            # requested below.
            "interpolationType": "None",
            "count": 0,
            "measurements": [],
        },
        status=200,
    )

    client = make_client()
    result = client.read_aggregated("temp", interval="1h", interpolation="Linear")

    assert result.interpolation_type == "None"

    sent_params = responses.calls[1].request.url
    assert "interpolation=Linear" in sent_params, "the request should still ask for Linear"


# -- timestamp: naive vs aware serialize identically -----------------------


def test_naive_and_aware_utc_timestamps_serialize_identically():
    naive = datetime(2026, 6, 15, 13, 45, 30)
    aware = datetime(2026, 6, 15, 13, 45, 30, tzinfo=timezone.utc)

    assert serialize_timestamp(naive) == serialize_timestamp(aware) == "2026-06-15T13:45:30Z"


def test_non_utc_aware_timestamp_converts_to_utc_before_serializing():
    # 15:45:30+02:00 is 13:45:30Z - if the client forgot to convert, this
    # would come out as "15:45:30Z", silently three hours wrong.
    plus_two = datetime(2026, 6, 15, 15, 45, 30, tzinfo=timezone(timedelta(hours=2)))
    assert serialize_timestamp(plus_two) == "2026-06-15T13:45:30Z"


@responses.activate
def test_write_serializes_naive_and_aware_timestamps_identically_over_http(make_client):
    responses.add(responses.POST, MEASUREMENTS_URL, json=_write_response_body(), status=200)
    responses.add(responses.POST, MEASUREMENTS_URL, json=_write_response_body(), status=200)

    client = make_client()
    naive = datetime(2026, 6, 15, 13, 45, 30)
    aware = datetime(2026, 6, 15, 13, 45, 30, tzinfo=timezone.utc)

    client.write("t", 1.0, timestamp=naive)
    client.write("t", 1.0, timestamp=aware)

    body_1 = json.loads(responses.calls[0].request.body)
    body_2 = json.loads(responses.calls[1].request.body)
    assert body_1["timestamp"] == body_2["timestamp"] == "2026-06-15T13:45:30Z"


# -- export ------------------------------------------------------------


@responses.activate
def test_export_measurements_returns_bytes_when_no_path_given(make_client):
    responses.add(
        responses.GET,
        f"{BASE_URL}/api/export/measurements/temp",
        body=b"timestamp,value\n2026-01-01T00:00:00Z,1.0\n",
        status=200,
        headers={
            "Content-Type": "text/csv",
            "Content-Disposition": 'attachment; filename="temp-export.csv"',
        },
    )

    client = make_client()
    result = client.export_measurements("temp", format="Csv")

    assert result.path is None
    assert result.content == b"timestamp,value\n2026-01-01T00:00:00Z,1.0\n"
    assert result.filename == "temp-export.csv"
    assert result.content_type == "text/csv"


@responses.activate
def test_export_measurements_streams_to_path(make_client, tmp_path):
    payload = b'{"measurements": []}'
    responses.add(
        responses.GET,
        f"{BASE_URL}/api/export/measurements/temp",
        body=payload,
        status=200,
        headers={
            "Content-Type": "application/json",
            "Content-Disposition": 'attachment; filename="temp-export.json"',
        },
    )

    client = make_client()
    dest = tmp_path / "out.json"
    result = client.export_measurements("temp", path=str(dest))

    assert result.content is None
    assert result.path == str(dest)
    assert dest.read_bytes() == payload


# -- connection-level failure never leaks a requests exception -------------


def test_connection_error_is_wrapped_after_retries_exhausted(make_client, sleeps, monkeypatch):
    import requests

    calls = {"n": 0}

    def _boom(*args, **kwargs):
        calls["n"] += 1
        raise requests.exceptions.ConnectionError("connection refused")

    client = make_client(max_retries=2)
    monkeypatch.setattr(client._session, "request", _boom)

    from taghistorian import TagHistorianConnectionError

    with pytest.raises(TagHistorianConnectionError) as excinfo:
        client.write("t", 1.0)

    assert excinfo.value.status_code is None
    assert excinfo.value.attempts == 3
    assert calls["n"] == 3
    assert len(sleeps) == 2


# -- retries disabled entirely -----------------------------------------


@responses.activate
def test_max_retries_zero_disables_retrying(sleeps):
    responses.add(
        responses.POST,
        MEASUREMENTS_URL,
        json={"error": "Rate limit exceeded", "retryAfterSeconds": "5"},
        status=429,
        headers={"Retry-After": "5"},
    )

    retry = RetryConfig(max_retries=0, sleep=sleeps.append)
    client = TagHistorianClient(api_key="test-key", base_url=BASE_URL, retry=retry)

    with pytest.raises(TagHistorianRateLimitError) as excinfo:
        client.write("t", 1.0)

    assert excinfo.value.attempts == 1
    assert len(responses.calls) == 1
    assert sleeps == []


# -- alerts ------------------------------------------------------------


@responses.activate
def test_list_active_alerts_parses_entity_list_without_customer_id_call(make_client):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json=[
            {
                "alertId": "aaaaaaaa-0000-0000-0000-000000000001",
                "ruleId": "bbbbbbbb-0000-0000-0000-000000000001",
                "customerId": CUSTOMER_ID,
                "tagName": "boiler.temperature",
                "ruleName": "Boiler overtemp",
                "message": "boiler.temperature exceeded 90",
                "value": 94.5,
                "threshold": 90.0,
                "severity": "Critical",
                "state": "Triggered",
                "triggeredAt": "2026-01-01T00:00:00Z",
                "acknowledgedAt": None,
                "resolvedAt": None,
            }
        ],
        status=200,
    )

    client = make_client()
    alerts = client.list_active_alerts()

    assert len(alerts) == 1
    alert = alerts[0]
    assert alert.alert_id == "aaaaaaaa-0000-0000-0000-000000000001"
    assert alert.tag_name == "boiler.temperature"
    assert alert.severity == "Critical"
    assert alert.state == "Triggered"
    assert alert.value == 94.5
    assert alert.acknowledged_at is None
    assert alert.resolved_at is None

    # Neither alert endpoint takes a customerId path segment (AlertsController
    # resolves it from the auth context, not the URL) - GET /api/customers/me
    # must never be called for this method.
    me_calls = [c for c in responses.calls if c.request.url == ME_URL]
    assert me_calls == []


@responses.activate
def test_list_active_alerts_parses_acknowledged_timestamp_when_present(make_client):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json=[
            {
                "alertId": "aaaaaaaa-0000-0000-0000-000000000002",
                "ruleId": "bbbbbbbb-0000-0000-0000-000000000002",
                "customerId": CUSTOMER_ID,
                "tagName": "boiler.pressure",
                "ruleName": "Low pressure",
                "message": "boiler.pressure below 1.0",
                "value": 0.8,
                "threshold": 1.0,
                "severity": "Warning",
                "state": "Acknowledged",
                "triggeredAt": "2026-01-01T00:00:00Z",
                "acknowledgedAt": "2026-01-01T00:05:00Z",
                "resolvedAt": None,
            }
        ],
        status=200,
    )

    client = make_client()
    alert = client.list_active_alerts()[0]

    assert alert.state == "Acknowledged"
    from datetime import datetime, timezone

    assert alert.acknowledged_at == datetime(2026, 1, 1, 0, 5, 0, tzinfo=timezone.utc)


@responses.activate
def test_list_alert_rules_parses_response_and_never_exposes_a_secret_field(make_client):
    responses.add(
        responses.GET,
        ALERT_RULES_URL,
        json=[
            {
                "ruleId": "cccccccc-0000-0000-0000-000000000001",
                "customerId": CUSTOMER_ID,
                "tagName": "boiler.temperature",
                "name": "Boiler overtemp",
                "description": "Fires when the boiler runs hot",
                "condition": "AboveThreshold",
                "threshold": 90.0,
                "threshold2": None,
                "webhookUrl": "https://example.com/hook",
                "hasWebhookSecret": True,
                "isEnabled": True,
                "cooldownSeconds": 300,
                "severity": "Critical",
                "createdAt": "2025-06-01T00:00:00Z",
                "lastTriggeredAt": "2026-01-01T00:00:00Z",
            }
        ],
        status=200,
    )

    client = make_client()
    rules = client.list_alert_rules()

    assert len(rules) == 1
    rule = rules[0]
    assert rule.rule_id == "cccccccc-0000-0000-0000-000000000001"
    assert rule.name == "Boiler overtemp"
    assert rule.condition == "AboveThreshold"
    assert rule.has_webhook_secret is True
    assert rule.is_enabled is True
    assert rule.cooldown_seconds == 300
    # The dataclass has no field a webhook secret could land in even if the
    # (never-sent-by-the-server) key showed up in the payload - only the
    # boolean flag.
    assert not hasattr(rule, "webhook_secret")

    me_calls = [c for c in responses.calls if c.request.url == ME_URL]
    assert me_calls == []


@responses.activate
def test_list_alert_rules_handles_no_webhook_and_no_last_triggered(make_client):
    responses.add(
        responses.GET,
        ALERT_RULES_URL,
        json=[
            {
                "ruleId": "cccccccc-0000-0000-0000-000000000002",
                "customerId": CUSTOMER_ID,
                "tagName": "boiler.pressure",
                "name": "Low pressure",
                "description": None,
                "condition": "BelowThreshold",
                "threshold": 1.0,
                "threshold2": None,
                "webhookUrl": None,
                "hasWebhookSecret": False,
                "isEnabled": False,
                "cooldownSeconds": 300,
                "severity": "Warning",
                "createdAt": "2025-06-01T00:00:00Z",
                "lastTriggeredAt": None,
            }
        ],
        status=200,
    )

    client = make_client()
    rule = client.list_alert_rules()[0]

    assert rule.webhook_url is None
    assert rule.has_webhook_secret is False
    assert rule.is_enabled is False
    assert rule.last_triggered_at is None


@responses.activate
def test_list_active_alerts_403_from_a_scope_that_lacks_read_raises_api_error(make_client):
    responses.add(
        responses.GET,
        ACTIVE_ALERTS_URL,
        json={"error": "Forbidden"},
        status=403,
    )

    client = make_client()
    with pytest.raises(TagHistorianAPIError) as excinfo:
        client.list_active_alerts()

    assert excinfo.value.status_code == 403


# -- the timeout each request is given -------------------------------------


@pytest.mark.parametrize(
    ("given", "sent"),
    [
        # Ten seconds to connect, 45 to answer: the API may take up to about
        # half a minute to answer a 503 for a key it could not check, and that
        # answer belongs to the 503 budget, not to the network-error retries.
        (None, (10.0, 45.0)),
        (7.5, 7.5),
        ((3.0, 12.0), (3.0, 12.0)),
    ],
)
def test_the_timeout_reaches_requests_as_given(monkeypatch, given, sent):
    import requests

    seen: list = []

    def _answer(method, url, **kwargs):
        seen.append(kwargs["timeout"])
        response = requests.Response()
        response.status_code = 200
        response._content = b"[]"
        return response

    kwargs = {} if given is None else {"timeout": given}
    client = TagHistorianClient(api_key="test-key", base_url=BASE_URL, **kwargs)
    monkeypatch.setattr(client._session, "request", _answer)

    client.list_active_alerts()

    assert seen == [sent]


# -- context manager closes the session -------------------------------------


def test_context_manager_closes_session(make_client):
    client = make_client()
    closed = {"value": False}
    original_close = client._session.close

    def _tracking_close():
        closed["value"] = True
        original_close()

    client._session.close = _tracking_close

    with client:
        pass

    assert closed["value"] is True
