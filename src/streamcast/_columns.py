"""A stream's columns, read from its JSON Schema, with no Arrow in sight.

**Why this exists apart from `_schema`.** The wire needs to know a stream's
shape at both ends — which columns are binary and in which encoding, which
are maps, which are nested — and a client should not need pyarrow to learn it.
So the JSON Schema vocabulary lives here, as plain frozen dataclasses, and
`_schema.to_arrow` is this parse followed by a pure mapping to `pa.Schema`.
The codec (`_codec`) and the filter (`_filter`) compile from these.

**The broker stays the one authority.** Its log's Arrow schema is the source;
the greeting carries `_schema.from_arrow` of it; and both ends compile from
`parse` of that same JSON — the broker from its own `from_arrow`, a client
from the greeting. One function reads the shape at both ends, so they cannot
read it differently, and a replayed frame keeps matching the live one it
repeats (invariant 10).

The rules — widths in `format`, `required` as presence and `"null"` as
nullability, the refusal of "optional with a non-null type", nested and
binary spellings — are `_schema`'s module docstring, which carries the
reasoning for each. Every refusal here is a `TypeError` whose message names
JSON Schema's vocabulary, because the caller wrote JSON Schema.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

if TYPE_CHECKING:
    from collections.abc import Mapping

Kind = Literal["bool", "int32", "int64", "float32", "float64", "string"]


@dataclass(frozen=True, slots=True)
class Scalar:
    """A boolean, integer, number or string column, with its width."""

    kind: Kind


@dataclass(frozen=True, slots=True)
class Binary:
    """Bytes, written on the JSON wire in `encoding` (one of `ENCODINGS`).

    `size` is the fixed width in bytes for `format: "bytesN"`, else None.
    """

    encoding: str
    size: int | None


@dataclass(frozen=True, slots=True)
class Struct:
    """An object with fixed fields, in the order `properties` gives them."""

    fields: tuple[Field, ...]


@dataclass(frozen=True, slots=True)
class Map:
    """An object with open string keys, every value of one type."""

    value: Field


@dataclass(frozen=True, slots=True)
class List:
    """An array, every item of one type."""

    item: Field


Type = Scalar | Binary | Struct | Map | List


@dataclass(frozen=True, slots=True)
class Field:
    """One named value: a column, a struct's field, a map's value or a list's item.

    A map's value is named `value` and a list's item `item`, as Arrow names
    them, so a mapping to Arrow needs no names of its own.
    """

    name: str
    type: Type
    nullable: bool


@dataclass(frozen=True, slots=True)
class Columns:
    """A stream's declared columns, in `properties` order — the wire's key order."""

    fields: tuple[Field, ...]

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(field.name for field in self.fields)

    def get(self, name: str) -> Field | None:
        """The column called `name`, or None if the stream has none."""
        for field in self.fields:
            if field.name == name:
                return field

        return None


# `(type, format)` to a scalar kind. `format` is where the width lives, because
# JSON Schema's `integer` and `number` do not carry one — and these are the
# format names JSON Schema already reserves, rather than a vocabulary invented
# here. Left out, the wider of each pair is chosen.
_SCALARS: Final[dict[tuple[str, str | None], Kind]] = {
    ("boolean", None): "bool",
    ("integer", None): "int64",
    ("integer", "int32"): "int32",
    ("integer", "int64"): "int64",
    ("number", None): "float64",
    ("number", "float"): "float32",
    ("number", "double"): "float64",
    ("string", None): "string",
}

# Refused with the reason rather than with a lookup failure. Each of these is
# something a JSON Schema may legitimately say and this stream cannot store,
# so the message names what litelink would have said one layer down.
_REASONS: Final[dict[str, str]] = {
    "null": "a null-only column carries nothing; give it a type and leave it out of `required`",
}

_FORMATS: Final[dict[str, str]] = {
    "date-time": "litelink stores epoch integers, not temporal types — use "
    '{"type": "integer"} and say microseconds in your own docs',
    "date": "litelink stores epoch integers, not temporal types",
    "time": "litelink stores epoch integers, not temporal types",
    "byte": 'binary is {"type": "string", "contentEncoding": "base64"} (or "base16")',
    "binary": 'binary is {"type": "string", "contentEncoding": "base64"} (or "base16")',
}

ENCODINGS: Final = ("base16", "base64")
"""How a binary value is written as JSON text, per column.

JSON has no bytes, so a binary column declares which: `base16` (hex) is what
OTLP/JSON uses for trace and span ids and what every trace tool shows, and
`base64` is JSON Schema's convention and a third smaller, for payloads.
"""


def parse(schema: Mapping[str, object]) -> Columns:
    """A JSON Schema object, as the columns it declares. Raises `TypeError`.

    Column ORDER is the order `properties` is written in, which is the order
    every frame's keys appear in and therefore part of the wire contract.
    Python dicts preserve insertion order and so does `json.loads`, so a
    schema read from a file keeps the shape its author gave it.
    """
    if schema.get("type") not in (None, "object"):
        msg = f"a stream's schema is a JSON object schema, not {schema.get('type')!r}"
        raise TypeError(msg)

    properties = schema.get("properties")
    if not isinstance(properties, dict) or not properties:
        msg = "a stream's schema needs a non-empty 'properties'"
        raise TypeError(msg)

    declared_required = schema.get("required", [])
    if not isinstance(declared_required, (list, tuple)):
        msg = f"'required' is a list of column names, not {declared_required!r}"
        raise TypeError(msg)

    unknown = [name for name in declared_required if name not in properties]
    if unknown:
        # Caught here rather than ignored, because a typo in `required` is a
        # column that silently became nullable.
        msg = f"'required' names columns that are not in 'properties': {unknown}"
        raise TypeError(msg)

    required = set(declared_required)

    return Columns(
        tuple(
            _field(name, name, spec, required=name in required)
            for name, spec in properties.items()
        )
    )


def _field(name: str, path: str, spec: object, *, required: bool) -> Field:
    """The field called `name`; `path` names it in a message (`res.pid`, `tags[]`)."""
    if not isinstance(spec, dict):
        msg = f"column {path!r}: expected a JSON Schema object, got {spec!r}"
        raise TypeError(msg)

    declared = spec.get("type")
    # The two signals are separate: `required` is about the KEY being present,
    # and `"null"` in the type is about the VALUE. A column has one bit for both.
    accepts_null = isinstance(declared, list) and "null" in declared
    if isinstance(declared, list):
        rest = [entry for entry in declared if entry != "null"]
        if len(rest) != 1:
            msg = (
                f"column {path!r}: a union of {declared} is not a column; "
                f"exactly one type, optionally with 'null'"
            )
            raise TypeError(msg)

        declared = rest[0]

    if not isinstance(declared, str):
        msg = f"column {path!r}: missing a 'type'"
        raise TypeError(msg)

    if declared in _REASONS:
        msg = f"column {path!r}: {_REASONS[declared]}"
        raise TypeError(msg)

    found = _nested_or_binary(path, declared, spec)
    if found is not None:
        _refuse_optional_non_null(
            path, declared, required=required, nullable=accepts_null
        )
        return Field(name, found, accepts_null)

    fmt = spec.get("format")
    if isinstance(fmt, str) and fmt in _FORMATS:
        msg = f"column {path!r}: format {fmt!r} — {_FORMATS[fmt]}"
        raise TypeError(msg)

    try:
        kind = _SCALARS[(declared, fmt if isinstance(fmt, str) else None)]
    except KeyError:
        known = sorted({f'"{t}"' for t, _ in _SCALARS})
        detail = f" with format {fmt!r}" if fmt else ""
        msg = (
            f"column {path!r}: type {declared!r}{detail} is not a column type. "
            f"Types: {', '.join(known)}; formats: int32, int64, float, double."
        )
        raise TypeError(msg) from None

    _refuse_optional_non_null(path, declared, required=required, nullable=accepts_null)

    return Field(name, Scalar(kind), accepts_null)


def _refuse_optional_non_null(
    path: str, declared: str, *, required: bool, nullable: bool
) -> None:
    """ "May be absent, but never null when present" — which this cannot express.

    An absent key IS a null here, so it is refused rather than widened, and
    streamcast never accepts a row its own declared schema would reject. See
    `_schema`'s module docstring's table. The same rule at every depth: a
    struct's fields are columns in miniature.

    Checked LAST, after the type is known good: a bad type that is also
    optional should hear about the type, which is the more specific complaint
    and the one worth fixing first.
    """
    if required or nullable:
        return

    msg = (
        f"column {path!r} is optional with a non-null type, which a stream "
        f"cannot express: a row that omits it stores NULL. Either add it to "
        f"'required', or make it nullable with "
        f'{{"type": [{declared!r}, "null"]}}.'
    )
    raise TypeError(msg)


def _nested_or_binary(
    path: str, declared: str, spec: Mapping[str, object]
) -> Type | None:
    """The type for a struct, list, map or binary spelling, or None.

    - `object` with `properties` is a **struct**: its fields follow every rule
      a top-level column does, `required` and nullability included.
    - `object` with `additionalProperties` set to a schema, and no
      `properties`, is a **map** from string keys — JSON has no other kind —
      to that schema. Both at once is refused: it is neither.
    - `array` with `items` is a **list** of that schema.
    - `string` with `contentEncoding` is **binary**, written on the wire in
      that encoding; `format: "bytesN"` makes it fixed-size, N bytes.
    """
    if declared == "object":
        properties = spec.get("properties")
        values = spec.get("additionalProperties")
        if isinstance(properties, dict) and properties:
            if isinstance(values, dict):
                msg = (
                    f"column {path!r}: both 'properties' and a schema for "
                    f"'additionalProperties' — a struct has fixed fields and a "
                    f"map has open ones; declare one"
                )
                raise TypeError(msg)

            required = _required(path, spec, properties)
            return Struct(
                tuple(
                    _field(key, f"{path}.{key}", child, required=key in required)
                    for key, child in properties.items()
                )
            )

        if isinstance(values, dict):
            return Map(_field("value", f"{path}[…]", values, required=True))

        msg = (
            f"column {path!r}: an object needs 'properties' (a struct) or a "
            f"schema for 'additionalProperties' (a map from string keys)"
        )
        raise TypeError(msg)

    if declared == "array":
        items = spec.get("items")
        if not isinstance(items, dict):
            msg = f"column {path!r}: an array needs a schema for 'items'"
            raise TypeError(msg)

        return List(_field("item", f"{path}[]", items, required=True))

    if declared == "string" and "contentEncoding" in spec:
        encoding = spec["contentEncoding"]
        if encoding not in ENCODINGS:
            msg = (
                f"column {path!r}: contentEncoding {encoding!r} is not one this "
                f"wire carries; use {' or '.join(ENCODINGS)}"
            )
            raise TypeError(msg)

        fmt = spec.get("format")
        if fmt is None:
            return Binary(str(encoding), None)

        if isinstance(fmt, str) and fmt.startswith("bytes") and fmt[5:].isdigit():
            return Binary(str(encoding), int(fmt[5:]))

        msg = (
            f"column {path!r}: format {fmt!r} on a binary column; the only "
            f"one is 'bytesN', for a fixed size of N bytes"
        )
        raise TypeError(msg)

    return None


def _required(path: str, spec: Mapping[str, object], properties: dict) -> set[str]:
    """A struct's `required`, checked as the top level's is."""
    declared = spec.get("required", [])
    if not isinstance(declared, (list, tuple)):
        msg = f"column {path!r}: 'required' is a list of field names, not {declared!r}"
        raise TypeError(msg)

    unknown = [key for key in declared if key not in properties]
    if unknown:
        msg = f"column {path!r}: 'required' names fields not in 'properties': {unknown}"
        raise TypeError(msg)

    return set(declared)


__all__ = [
    "ENCODINGS",
    "Binary",
    "Columns",
    "Field",
    "Kind",
    "List",
    "Map",
    "Scalar",
    "Struct",
    "Type",
    "parse",
]
