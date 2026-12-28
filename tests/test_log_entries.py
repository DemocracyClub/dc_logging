import datetime
import json

import pytest

from dc_logging_client.log_entries import PostcodeLogEntry


@pytest.mark.parametrize("kwargs", [{}, {"timestamp": None}])
def test_default_timestamp_has_offset(kwargs):
    entry = PostcodeLogEntry(dc_product="WCIVF", postcode="SW1A 1AA", **kwargs)
    assert entry.timestamp.utcoffset() is not None
    line = json.loads(entry.as_log_line())
    assert line["timestamp_iso"] == entry.timestamp.isoformat(
        timespec="milliseconds"
    )


@pytest.mark.parametrize("offset", ["+01:00", "+00:00"])
def test_repeated_hour_round_trip(offset):
    # Both occurrences of 01:30 on the day the UK clocks go back.
    value = datetime.datetime.fromisoformat(
        f"2025-10-26T01:30:00.123456{offset}"
    )
    entry = PostcodeLogEntry(
        dc_product="WDIV", postcode="SW1A 1AA", timestamp=value
    )
    line = json.loads(entry.as_log_line())
    assert entry.timestamp == value
    assert line["timestamp"] == "2025-10-26 01:30:00.123"
    assert line["timestamp_iso"] == f"2025-10-26T01:30:00.123{offset}"

    event = json.loads(entry.as_lambda_payload())
    assert "timestamp_iso" not in event
    assert json.loads(PostcodeLogEntry(**event).as_log_line()) == line


def test_legacy_timestamp_has_no_inferred_offset():
    entry = PostcodeLogEntry(
        dc_product="WCIVF",
        postcode="SW1A 1AA",
        timestamp="2022-05-05 14:00:00.000",
    )
    line = json.loads(entry.as_log_line())
    assert line["timestamp"] == "2022-05-05 14:00:00.000"
    assert line["timestamp_iso"] is None
