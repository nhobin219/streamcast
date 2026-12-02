"""JSON Schema in, Arrow out — and back again for the greeting.

**The conversion belongs here, not in litelink.** litelink speaks Arrow and is
deliberately format-agnostic about what it stores; streamcast is specifically
about JSON websockets. The layer that maps one onto the other sits on the side
that knows about JSON, and putting it in litelink would make a JSON codec part
of the public surface of a library whose value is being general.

What that buys is an import list of one — a caller declares columns without
reaching for `pyarrow` — and a stream that can publish its own shape, which is
what a subscriber in another language actually wants:

    {"type": "object",
     "properties": {"event_ts": {"type": "integer"},
                    "price":    {"type": "number"},
                    "side":     {"type": "integer", "format": "int32"}},
     "required": ["event_ts", "price", "side"]}

**JSON Schema does not say enough, which is the whole difficulty.** `integer`
does not choose between int32 and int64, and `number` does not choose between
float32 and float64 — so `format` carries the width, using the names JSON
Schema already reserves for it (`int32`, `int64`, `float`, `double`). Left out,
the wider of each pair is chosen: a feed that overflows an int32 is a silent
wrong answer, and a feed that would have fitted one costs four bytes a row.

**`required` is about PRESENCE, not nullability**, and conflating the two is
the easy mistake here. Checked against a real validator rather than believed —
`tests/test_schema.py` asserts this table against `jsonschema`, which rejects
a null by the `type` keyword and an absence by `required`:

    schema                      {"c": "x"}   {"c": null}   {}
    required + "string"         valid        INVALID type  INVALID required
    required + ["string","null"] valid       valid         INVALID required
    optional + "string"         valid        INVALID type  valid
    optional + ["string","null"] valid       valid         valid

Arrow has two states, not four: a column is nullable or it is not, and there
is no "absent" — a row that omits a column stores NULL for it. So

    nullable = (not in `required`) or ("null" in its type)

and three of those four rows map exactly. The fourth, **optional with a
non-null type, is refused** rather than widened. It means "may be absent, but
never null when present", which this cannot express: an absent key IS a null
here. Accepting it would make streamcast take rows the declared schema
rejects, and a schema that means something other than what it says is the
failure this library has already been bitten by. The message names both fixes
— mark it required, or add `"null"` to its type.

The consequence is a clean rule: **every property is either required with a
plain type, or nullable through its type.** And every schema this publishes is
one it would accept, because `from_arrow` emits the null union.

**The JSON Schema half lives in `_columns`**, which reads a schema into
plain dataclasses with no pyarrow, so the codec and the filter can compile
from it at either end of the wire. Every rule below, and every refusal, is
applied there; this module maps what it found onto Arrow, and back.

**It refuses up front what litelink would refuse at the first append.** A
schema with a `date-time`, an unsigned or narrow integer, or a union is
rejected here, where the message can name JSON Schema's own vocabulary, rather
than inside `litelink.new` where it names Arrow's.

**Nested and binary columns follow the same rules at every depth:**

    object + properties             struct   (fields follow every rule above)
    object + additionalProperties   map      (string keys; JSON has no others)
    array  + items                  list
    string + contentEncoding        binary   ("base16" or "base64"; see `_columns.ENCODINGS`)
      + format "bytesN"             fixed_size_binary(N)

A binary column's encoding is how its value is written on the JSON wire, and
it is kept in the Arrow field's metadata so a reopened log still knows it —
see `_codec`, which does the converting.

One caveat this module cannot fix, only document: **JSON integers beyond 2^53
do not survive every parser.** msgspec and Python carry int64 exactly, but a
JavaScript subscriber silently rounds — so a nanosecond `event_ts` is past it
and a microsecond one, which is what the examples use, is not.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

import pyarrow as pa
from streamcast_client._columns import Binary, Field, Map, Scalar, Struct, parse

if TYPE_CHECKING:
    from collections.abc import Mapping

    from streamcast_client._columns import Kind

# `_columns.Kind` to Arrow. The JSON Schema spelling of each width is
# `_columns`'; this is only what each one is in Arrow.
_SCALARS: Final[dict[Kind, pa.DataType]] = {
    "bool": pa.bool_(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "float32": pa.float32(),
    "float64": pa.float64(),
    "string": pa.string(),
}

# The inverse, and it is not simply `_columns` reversed: the widths are stated
# explicitly on the way out, so a schema that round-trips is a schema whose
# reader is told which one it got. An `integer` published without a format
# would be read back as int64 and be wrong for an int32 column.
#
# A nullable column is published as a UNION with "null", not merely left out
# of `required`: a subscriber validating against this needs to know the value
# may be null, and `required` does not say that (see the module docstring).
_FROM_ARROW: Final[list[tuple[object, dict[str, str]]]] = [
    (pa.types.is_boolean, {"type": "boolean"}),
    (pa.types.is_int32, {"type": "integer", "format": "int32"}),
    (pa.types.is_int64, {"type": "integer", "format": "int64"}),
    (pa.types.is_float32, {"type": "number", "format": "float"}),
    (pa.types.is_float64, {"type": "number", "format": "double"}),
    (pa.types.is_string, {"type": "string"}),
    (pa.types.is_large_string, {"type": "string"}),
]

ENCODING: Final = b"streamcast.encoding"
"""The Arrow field-metadata key a binary column's wire encoding is kept under.

In the field rather than beside the schema because litelink keeps field
metadata through `new` and `open`, at every depth — measured — so a log
reopened by a later process still knows which of its columns go out as hex.
"""


def to_arrow(schema: Mapping[str, object]) -> pa.Schema:
    """A JSON Schema object, as the `pa.schema` litelink wants.

    `_columns.parse` reads it — every rule and every refusal is there, so a
    client that compiles its codec from the same JSON without pyarrow reads it
    the same way — and this maps the columns it found onto Arrow, in the order
    `properties` is written in, which is the order every frame's keys appear in.
    """
    return pa.schema([_arrow(field) for field in parse(schema).fields])


def _arrow(field: Field) -> pa.Field:
    """One column as Arrow; a binary column keeps its encoding in its metadata."""
    kind = field.type
    metadata = None
    arrow: pa.DataType
    if isinstance(kind, Scalar):
        arrow = _SCALARS[kind.kind]
    elif isinstance(kind, Binary):
        arrow = pa.binary() if kind.size is None else pa.binary(kind.size)
        metadata = {ENCODING: kind.encoding.encode()}
    elif isinstance(kind, Struct):
        arrow = pa.struct([_arrow(child) for child in kind.fields])
    elif isinstance(kind, Map):
        arrow = pa.map_(pa.string(), _arrow(kind.value))
    else:
        arrow = pa.list_(_arrow(kind.item))

    return pa.field(field.name, arrow, nullable=field.nullable, metadata=metadata)


def from_arrow(schema: pa.Schema) -> dict[str, object]:
    """The inverse, for publishing a stream's shape to its subscribers.

    Widths are stated explicitly — see `_FROM_ARROW` — so what a subscriber
    reads back is what the column actually is, and so that `to_arrow` of this
    is the schema it started from. Nested types and binary follow the same
    rule at every depth.

    A nullable column is published as `["string", "null"]` rather than merely
    omitted from `required`, because `required` is about presence and a
    subscriber validating against this needs to know the value may be null.
    That also makes everything published here something `to_arrow` accepts.
    """
    return _object(list(schema))


def _object(fields: list[pa.Field]) -> dict[str, object]:
    properties = {field.name: _spell(field) for field in fields}
    required = [field.name for field in fields if not field.nullable]

    return {"type": "object", "properties": properties, "required": required}


def _spell(field: pa.Field) -> dict[str, object]:
    """One field's JSON Schema, nullability included."""
    kind = field.type
    published: dict[str, object]
    if pa.types.is_struct(kind):
        published = {
            **_object([kind.field(i) for i in range(kind.num_fields)]),
            "additionalProperties": False,
        }
    elif pa.types.is_map(kind):
        published = {"type": "object", "additionalProperties": _spell(kind.item_field)}
    elif pa.types.is_list(kind):
        published = {"type": "array", "items": _spell(kind.value_field)}
    elif pa.types.is_fixed_size_binary(kind) or pa.types.is_binary(kind):
        published = {"type": "string", "contentEncoding": encoding(field)}
        if pa.types.is_fixed_size_binary(kind):
            published["format"] = f"bytes{kind.byte_width}"
    else:
        for matches, spec in _FROM_ARROW:
            if matches(kind):  # ty: ignore[call-non-callable]
                published = dict(spec)
                break

        else:
            msg = f"column {field.name!r}: {kind} has no JSON Schema spelling"
            raise TypeError(msg)

    if field.nullable:
        published["type"] = [published["type"], "null"]

    return published


def encoding(field: pa.Field) -> str:
    """A binary field's wire encoding, from its metadata.

    base64 when none is recorded — a log created before this existed, or
    opened from litelink directly — because that is what the wire already
    sent for bytes: msgspec writes them as base64.
    """
    found = (field.metadata or {}).get(ENCODING)
    return found.decode() if found else "base64"


__all__ = ["ENCODING", "encoding", "from_arrow", "to_arrow"]
