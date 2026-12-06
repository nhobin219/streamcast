"""OTel's metric data point as a stream's row: the schema's one home.

`METRICS_SCHEMA` is what a metrics stream is declared with
(`streamcast-watch spec --stream NAME` prints it), what the watch's
publisher writes and its alerter reads, and what `examples/otel/` publishes
and re-exports as OTLP. The examples import it from here rather than keeping
a copy: two copies of a stream's schema drift, and a stream declared from one
then refuses rows built against the other.

**How a metric maps onto rows**, beyond what it shares with a log record:

* One row per DATA POINT, not per export. An export nests resource, scope,
  metric and points; the point is what you query, so each is a row carrying
  its metric's name, unit, type and temporality beside its own values.
* `type` is one of `sum`, `gauge`, `histogram` and `exponential_histogram`,
  and only that kind's columns are set.
* A number is `value_int` or `value_double`, as OTLP keeps it: an int64
  counter must not round through a double.
* `temporality` is OTLP's number: 1 delta, 2 cumulative, null for a gauge.
* Attributes are a map of OTel's `AnyValue`, one field of which is set.

The pieces OTel's log and span records share with a metric (`ANY_VALUE`,
`ATTRIBUTES`, `TRACE_ID`, `SPAN_ID`, `SCOPE`) live here too, beside the one
schema in this package that uses them, so `examples/otel/common.py` imports
them for the log and span schemas as well.

Plain dicts and no OpenTelemetry import: the watch reads rows, it does not
run an SDK.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Final

# -- the schema pieces --------------------------------------------------------------

ANY_VALUE: dict[str, Any] = {
    "type": "object",
    "properties": {
        "string_value": {"type": ["string", "null"]},
        "bool_value": {"type": ["boolean", "null"]},
        "int_value": {"type": ["integer", "null"]},
        "double_value": {"type": ["number", "null"]},
        "bytes_value": {"type": ["string", "null"], "contentEncoding": "base64"},
        "json_value": {"type": ["string", "null"]},
    },
    "required": [],
    "additionalProperties": False,
}
"""OTel's `AnyValue`: exactly one field set, or none for an empty value."""

ATTRIBUTES: dict[str, Any] = {
    "type": ["object", "null"],
    "additionalProperties": ANY_VALUE,
}

TRACE_ID: dict[str, Any] = {
    "type": ["string", "null"],
    "contentEncoding": "base16",
    "format": "bytes16",
}

SPAN_ID: dict[str, Any] = {
    "type": ["string", "null"],
    "contentEncoding": "base16",
    "format": "bytes8",
}

SCOPE: dict[str, Any] = {
    "type": ["object", "null"],
    "properties": {
        "name": {"type": ["string", "null"]},
        "version": {"type": ["string", "null"]},
    },
    "required": [],
    "additionalProperties": False,
}


def _list_of(items: dict[str, Any]) -> dict[str, Any]:
    return {"type": ["array", "null"], "items": items}


def _struct(properties: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": ["object", "null"],
        "properties": properties,
        "required": [],
        "additionalProperties": False,
    }


COUNTS = _list_of({"type": "integer"})
BUCKETS = _struct(
    {
        "offset": {"type": ["integer", "null"], "format": "int32"},
        "bucket_counts": COUNTS,
    }
)
"""One side of an exponential histogram: counts from bucket `offset` up."""

METRICS_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "time_unix_nano": {"type": "integer"},
        "start_time_unix_nano": {"type": ["integer", "null"]},
        "service": {"type": ["string", "null"]},
        "name": {"type": "string"},
        "description": {"type": ["string", "null"]},
        "unit": {"type": ["string", "null"]},
        "type": {"type": "string"},
        "temporality": {"type": ["integer", "null"], "format": "int32"},
        "is_monotonic": {"type": ["boolean", "null"]},
        "attributes": ATTRIBUTES,
        # A sum or a gauge: exactly one of the two.
        "value_int": {"type": ["integer", "null"]},
        "value_double": {"type": ["number", "null"]},
        # A histogram, either kind.
        "count": {"type": ["integer", "null"]},
        "sum": {"type": ["number", "null"]},
        "min": {"type": ["number", "null"]},
        "max": {"type": ["number", "null"]},
        # An explicit-bucket histogram: `len(bounds) + 1` counts.
        "bucket_counts": COUNTS,
        "explicit_bounds": _list_of({"type": "number"}),
        # An exponential histogram.
        "scale": {"type": ["integer", "null"], "format": "int32"},
        "zero_count": {"type": ["integer", "null"]},
        "positive": BUCKETS,
        "negative": BUCKETS,
        "flags": {"type": ["integer", "null"], "format": "int32"},
        "exemplars": _list_of(
            _struct(
                {
                    "time_unix_nano": {"type": ["integer", "null"]},
                    "value_int": {"type": ["integer", "null"]},
                    "value_double": {"type": ["number", "null"]},
                    "trace_id": TRACE_ID,
                    "span_id": SPAN_ID,
                    "filtered_attributes": ATTRIBUTES,
                }
            )
        ),
        "scope": SCOPE,
        "resource": ATTRIBUTES,
    },
    "required": ["time_unix_nano", "name", "type"],
}

METRIC_NAME: Final = re.compile(r"[A-Za-z][A-Za-z0-9_./-]{0,254}")
"""OpenTelemetry's instrument name syntax, which every metric `name` here
follows: an ASCII letter, then up to 254 letters, digits, `_`, `.`, `-` or
`/` (the OTel metrics API specification, "Instrument name syntax"). Matched
whole (`fullmatch`). A rule may name any metric that fits it: a service that
publishes its own metrics is alertable with rule entries alone."""

# -- reading a row ------------------------------------------------------------------

Scalar = str | bool | int | float | bytes
"""An attribute's value as the watch compares it: hashable, so it can key a
series."""

_FIELDS = ("string_value", "bool_value", "int_value", "double_value", "bytes_value")


def scalar(any_value: Mapping[str, Any] | None) -> Scalar | None:
    """An `AnyValue` struct as one hashable value, or None when none is set.

    Arrays and key-value lists are stored as JSON text (`json_value`) and are
    compared as that text: a series key must be hashable, and a rule that
    matches on an array attribute is not one the watch has.
    """
    if not any_value:
        return None

    for field in (*_FIELDS, "json_value"):
        found = any_value.get(field)
        if found is not None:
            return found

    return None


def number(row: Mapping[str, Any]) -> float | None:
    """A sum's or a gauge's value, or None for a histogram or an empty point."""
    if row.get("value_int") is not None:
        return float(row["value_int"])

    if row.get("value_double") is not None:
        return float(row["value_double"])

    return None


def point(
    name: str,
    value: int | float,
    *,
    at: float,
    service: str,
    attributes: Mapping[str, str] | None = None,
    kind: str = "gauge",
    temporality: int | None = None,
    is_monotonic: bool | None = None,
) -> dict[str, Any]:
    """One numeric data point as a `METRICS_SCHEMA` row, observed at `at`
    (seconds since the epoch), with text attributes."""
    return {
        "time_unix_nano": int(at * 1e9),
        "service": service,
        "name": name,
        "type": kind,
        "temporality": temporality,
        "is_monotonic": is_monotonic,
        "attributes": {
            key: {"string_value": text} for key, text in (attributes or {}).items()
        },
        "value_int" if isinstance(value, int) else "value_double": value,
    }
