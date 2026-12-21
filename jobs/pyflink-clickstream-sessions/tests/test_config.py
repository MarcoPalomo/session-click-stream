import pytest

from clickstream.config import OffsetSpec, parse_starting_offsets, parse_stop_at


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("committed", OffsetSpec("committed")),
        (" EARLIEST ", OffsetSpec("earliest")),
        ("latest", OffsetSpec("latest")),
        ("timestamp:1766300000000", OffsetSpec("timestamp", 1766300000000)),
    ],
)
def test_starting_offsets(raw, expected):
    assert parse_starting_offsets(raw) == expected


def test_stop_at_defaults_and_bounds():
    assert parse_stop_at("none") == OffsetSpec("none")
    assert parse_stop_at("latest") == OffsetSpec("latest")
    assert parse_stop_at("timestamp:42") == OffsetSpec("timestamp", 42)


@pytest.mark.parametrize("raw", ["", "yesterday", "timestamp:", "timestamp:-1", "timestamp:abc"])
def test_invalid_specs_fail_fast(raw):
    with pytest.raises(ValueError):
        parse_starting_offsets(raw)


def test_none_is_not_a_starting_offset():
    with pytest.raises(ValueError):
        parse_starting_offsets("none")
