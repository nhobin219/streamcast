"""`_columns` — a stream's shape read from JSON Schema, with no pyarrow.

The broker stays the schema's authority: its log's Arrow schema is the source,
the greeting carries `from_arrow` of it, and both ends compile their codec from
`parse` of that JSON. These tests hold the three things that has to keep true:
the two ends read the same columns, every refusal says what it said when Arrow
did the reading, and the modules a client compiles from reach no Arrow.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import litelink
import pyarrow as pa
import pytest
from streamcast_client import _filter
from streamcast_client._codec import NONE, from_greeting
from streamcast_client._columns import (
    Binary,
    Columns,
    Field,
    List,
    Map,
    Scalar,
    Struct,
    parse,
)
from streamcast_client._errors import ProtocolError

import streamcast
from streamcast._schema import from_arrow, to_arrow
from tests.test_schema import TRADES
from tests.test_types import SCHEMA

SOURCE = Path(__file__).parents[1] / "client" / "src" / "streamcast_client"

# What a client must be able to load without. The broker's dependencies:
# Arrow and the storage under it, and the web stack.
HEAVY = (
    "duckdb",
    "fastapi",
    "litelink",
    "psycopg",
    "pyarrow",
    "pydantic",
    "pyiceberg",
    "starlette",
    "uvicorn",
)


def one(spec: dict[str, Any], *, required: bool = True) -> dict[str, Any]:
    return {"properties": {"c": spec}, "required": ["c"] if required else []}


# `tests/test_types.py`'s schema — every binary and nested spelling — read as
# a client must read it. Written out rather than derived, so a `parse` that
# drops an encoding or a nullability on both sides still fails here.
EXPECTED = Columns(
    (
        Field("ts", Scalar("int64"), nullable=False),
        Field("trace_id", Binary("base16", 16), nullable=False),
        Field("blob", Binary("base64", None), nullable=True),
        Field(
            "attrs",
            Map(Field("value", Scalar("string"), nullable=True)),
            nullable=False,
        ),
        Field(
            "res",
            Struct(
                (
                    Field("service", Scalar("string"), nullable=False),
                    Field("pid", Scalar("int64"), nullable=True),
                )
            ),
            nullable=False,
        ),
        Field("tags", List(Field("item", Scalar("string"), nullable=False)), True),
        Field(
            "nested",
            Map(
                Field(
                    "value",
                    Struct((Field("b", Binary("base16", None), nullable=True),)),
                    nullable=False,
                )
            ),
            nullable=True,
        ),
    )
)

CORPUS = [
    TRADES,
    SCHEMA,
    *(
        one(spec)
        for spec in (
            {"type": "boolean"},
            {"type": "integer"},
            {"type": "integer", "format": "int64"},
            {"type": "integer", "format": "int32"},
            {"type": "number"},
            {"type": "number", "format": "double"},
            {"type": "number", "format": "float"},
            {"type": "string"},
            {"type": ["integer", "null"]},
            {"type": "string", "contentEncoding": "base64", "format": "bytes4"},
            {"type": ["array", "null"], "items": {"type": ["number", "null"]}},
        )
    ),
    one({"type": ["string", "null"]}, required=False),
]


@pytest.mark.parametrize("schema", CORPUS)
def test_the_broker_and_a_client_see_the_same_columns(schema):
    """A client parses what the caller wrote; the broker, its log's spelling of it.

    The broker compiles from `parse(from_arrow(declared))` and a client from
    `parse(greeting.schema)`, which is the same JSON. They match only if the
    trip through Arrow keeps every encoding, width and nullability.
    """
    client = parse(schema)
    broker = parse(from_arrow(to_arrow(schema)))

    assert broker == client
    if schema is SCHEMA:
        assert client == EXPECTED


# Every refusal, with the message `_schema.to_arrow` gave when it read JSON
# Schema into Arrow itself. Exact, because a refusal reaches the caller as a
# sentence, and the sentence names the fix.
_TYPES = (
    'Types: "boolean", "integer", "number", "string"; '
    "formats: int32, int64, float, double."
)
_OPTIONAL = (
    "is optional with a non-null type, which a stream cannot express: a row "
    "that omits it stores NULL. Either add it to 'required', or make it "
    "nullable with "
)
REFUSALS = [
    (
        one({"type": "object"}),
        "column 'c': an object needs 'properties' (a struct) or a schema for "
        "'additionalProperties' (a map from string keys)",
    ),
    (one({"type": "array"}), "column 'c': an array needs a schema for 'items'"),
    (
        one({"type": "null"}),
        "column 'c': a null-only column carries nothing; give it a type and "
        "leave it out of `required`",
    ),
    (
        one({"type": "string", "format": "date-time"}),
        "column 'c': format 'date-time' — litelink stores epoch integers, not "
        'temporal types — use {"type": "integer"} and say microseconds in your '
        "own docs",
    ),
    (
        one({"type": "string", "format": "byte"}),
        "column 'c': format 'byte' — binary is "
        '{"type": "string", "contentEncoding": "base64"} (or "base16")',
    ),
    (
        one({"type": "string", "contentEncoding": "base32"}),
        "column 'c': contentEncoding 'base32' is not one this wire carries; "
        "use base16 or base64",
    ),
    (
        one({"type": "integer", "format": "int8"}),
        f"column 'c': type 'integer' with format 'int8' is not a column type. {_TYPES}",
    ),
    (
        one({"type": "integer", "format": "uint64"}),
        f"column 'c': type 'integer' with format 'uint64' is not a column type. {_TYPES}",
    ),
    (one({"type": "wat"}), f"column 'c': type 'wat' is not a column type. {_TYPES}"),
    (one({}), "column 'c': missing a 'type'"),
    (
        one({"type": ["integer", "string"]}),
        "column 'c': a union of ['integer', 'string'] is not a column; exactly "
        "one type, optionally with 'null'",
    ),
    (
        {"properties": {"c": "integer"}, "required": ["c"]},
        "column 'c': expected a JSON Schema object, got 'integer'",
    ),
    (
        one({"type": "integer"}, required=False),
        f"column 'c' {_OPTIONAL}" + """{"type": ['integer', "null"]}.""",
    ),
    (
        one(
            {
                "type": "object",
                "properties": {"a": {"type": "integer"}},
                "required": ["a"],
            },
            required=False,
        ),
        f"column 'c' {_OPTIONAL}" + """{"type": ['object', "null"]}.""",
    ),
    (
        one({"type": "object", "properties": {"a": {"type": "integer"}}}),
        f"column 'c.a' {_OPTIONAL}" + """{"type": ['integer', "null"]}.""",
    ),
    (
        one(
            {
                "type": "object",
                "properties": {"a": {"type": "integer"}},
                "required": ["a"],
                "additionalProperties": {"type": "string"},
            }
        ),
        "column 'c': both 'properties' and a schema for 'additionalProperties' "
        "— a struct has fixed fields and a map has open ones; declare one",
    ),
    (
        one(
            {
                "type": "object",
                "properties": {"a": {"type": "integer"}},
                "required": "a",
            }
        ),
        "column 'c': 'required' is a list of field names, not 'a'",
    ),
    (
        one(
            {
                "type": "object",
                "properties": {"a": {"type": "integer"}},
                "required": ["b"],
            }
        ),
        "column 'c': 'required' names fields not in 'properties': ['b']",
    ),
    (
        one(
            {
                "type": "object",
                "additionalProperties": {"type": "integer", "format": "int8"},
            }
        ),
        f"column 'c[…]': type 'integer' with format 'int8' is not a column type. "
        f"{_TYPES}",
    ),
    (
        one({"type": "array", "items": {"type": "null"}}),
        "column 'c[]': a null-only column carries nothing; give it a type and "
        "leave it out of `required`",
    ),
    (
        one({"type": "string", "contentEncoding": "base16", "format": "uuid"}),
        "column 'c': format 'uuid' on a binary column; the only one is "
        "'bytesN', for a fixed size of N bytes",
    ),
    ({"properties": {}}, "a stream's schema needs a non-empty 'properties'"),
    ({}, "a stream's schema needs a non-empty 'properties'"),
    (
        {"type": "array", "properties": {"c": {"type": "integer"}}},
        "a stream's schema is a JSON object schema, not 'array'",
    ),
    (
        {"properties": {"c": {"type": "integer"}}, "required": "c"},
        "'required' is a list of column names, not 'c'",
    ),
    (
        {"properties": {"c": {"type": "integer"}}, "required": ["typo"]},
        "'required' names columns that are not in 'properties': ['typo']",
    ),
]


@pytest.mark.parametrize(("schema", "message"), REFUSALS)
def test_every_refusal_keeps_its_message(schema, message):
    """`parse` refuses it with the sentence it had, and `to_arrow` still does."""
    with pytest.raises(TypeError) as parsed:
        parse(schema)

    assert str(parsed.value) == message

    with pytest.raises(TypeError) as arrow:
        to_arrow(schema)

    assert str(arrow.value) == message


def _imports(path: Path) -> list[str]:
    """Every module `path` imports, at any depth — `TYPE_CHECKING` included.

    `from streamcast_client import _x` names its submodule.
    """
    found = []
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            found += [alias.name for alias in node.names]

        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            found.append(node.module)
            if node.module == "streamcast_client":
                found += [f"streamcast_client.{alias.name}" for alias in node.names]

    return found


def test_codec_filter_and_columns_import_no_arrow():
    """What a client compiles its codec and filter from reaches nothing heavy.

    The closure over this package's own modules, from `_columns`, `_codec`
    and `_filter`. The complete client package boundary is checked separately.
    """
    queue = [
        "streamcast_client._columns",
        "streamcast_client._codec",
        "streamcast_client._filter",
    ]
    seen: set[str] = set()
    heavy = []
    while queue:
        module = queue.pop()
        if module in seen:
            continue

        seen.add(module)
        path = SOURCE / f"{module.removeprefix('streamcast_client.')}.py"
        for name in _imports(path):
            if (
                name.startswith("streamcast_client.")
                and (SOURCE / f"{name.removeprefix('streamcast_client.')}.py").exists()
            ):
                queue.append(name)
            elif name.split(".")[0] in HEAVY:
                heavy.append(f"{module}: {name}")

    assert "streamcast_client._errors" in seen, (
        "the walk followed the package's imports"
    )
    assert not heavy, "\n".join(heavy)


def test_a_schema_this_build_cannot_read_gets_no_codec():
    """A newer broker's spelling gives `NONE` on the client, not an error."""
    assert from_greeting(one({"type": "integer", "format": "int128"})) is NONE
    assert from_greeting(None) is NONE

    codec = from_greeting(from_arrow(to_arrow(SCHEMA)))
    assert codec.outbound is not None
    assert codec.outbound({"trace_id": b"\x01\xff"}) == {"trace_id": "01ff"}


@pytest.mark.parametrize(("column", "kind"), [("res", "struct"), ("tags", "list")])
def test_a_filter_on_a_nested_column_is_refused(column, kind):
    with pytest.raises(ProtocolError, match=f"'{column}', which is {kind};"):
        _filter.prepare({column: "x"}, parse(SCHEMA))


def test_a_binary_filter_value_is_decoded_in_its_columns_encoding():
    prepared = _filter.prepare(
        {"trace_id": ["00ff", "0102"], "blob": "AP8A", "ts": 1}, parse(SCHEMA)
    )
    assert prepared == {
        "trace_id": [b"\x00\xff", b"\x01\x02"],
        "blob": b"\x00\xff\x00",
        "ts": 1,
    }


async def test_a_log_with_no_columns_of_its_own_still_opens(tmp_path):
    """Its greeting's `properties` is empty, which `parse` refuses as a schema.

    The broker serves such a log as it always has: no columns, nothing to
    convert, and a row of nothing appends.
    """
    log = litelink.new(
        tmp_path, "bare", schema=pa.schema([pa.field("streamcast_ts", pa.int64())])
    )
    stream = streamcast.StreamHandle("bare", log=log)
    try:
        assert stream.schema == {"type": "object", "properties": {}, "required": []}
        assert await stream.send({}) == 1
    finally:
        await stream.aclose()
        log.close()
