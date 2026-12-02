"""A replay read in pages is the replay read in one scan, row for row.

`_log.replay` reads its range a page of offsets to a scan (`_log._paged`), so
what it holds at once is a page rather than the range. Everything a single
scan guaranteed has to survive the cut: every row once, in offset order, the
bytes the live frame carried, the first row whatever the filter says, and no
hole when the log changes between two pages. These tests set the page budget
to a few rows, so a 80-row log is read in dozens of pages, across the seam
between the sealed table and the buffer.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import litelink
import pyarrow as pa
import pytest
from streamcast_client import _filter
from streamcast_client._protocol import decode
from websockets.exceptions import ConnectionClosedOK
from websockets.frames import Close

import streamcast
from streamcast import _log
from streamcast._schema import to_arrow

if TYPE_CHECKING:
    from collections.abc import Iterator

    from litelink import WriteHandle

SCHEMA = _log.with_system(
    pa.schema(
        [
            pa.field("key", pa.string(), nullable=False),
            pa.field("n", pa.int64(), nullable=False),
            pa.field("flag", pa.bool_()),
            pa.field("x", pa.float64()),
            pa.field("tag", pa.string()),
        ]
    )
)
SEALED = 60
BUFFERED = 20


def row(i: int) -> dict[str, Any]:
    return {
        "key": "it's" if i == 41 else f"k{i % 5}",
        "n": i,
        "flag": i % 3 == 0,
        "x": float(i % 4),
        "tag": None if i % 2 else f"t{'x' * (i % 7)}",
    }


@pytest.fixture
def log(tmp_path) -> Iterator[WriteHandle]:
    """Offsets 1-60 sealed into several files, 61-80 in the buffer.

    `row(i)` is at offset `i + 1`.
    """
    handle = litelink.new(
        tmp_path,
        "pages",
        schema=SCHEMA,
        config=litelink.LogConfig(
            target_seal_size=2 * 1024,
            compact_min_files=1_000,
        ),
    )
    with handle:
        handle.extend([{**row(i), _log.STAMP: 1_000 + i} for i in range(SEALED)])
        while handle.seal(flush=True) is not None:
            pass

        handle.extend(
            [
                {**row(i), _log.STAMP: 1_000 + i}
                for i in range(SEALED, SEALED + BUFFERED)
            ]
        )
        assert handle.staging_files() > 1
        assert handle.coverage().buffer == (SEALED + 1, SEALED + BUFFERED + 1)
        yield handle


@pytest.fixture
def pages(monkeypatch) -> list[tuple[int, int]]:
    """`(rows, Arrow bytes)` of every page a replay reads, as it measured them."""
    seen: list[tuple[int, int]] = []
    close = _log.Measured.close

    def recording(self):
        seen.append((self.rows, self.nbytes))
        close(self)

    monkeypatch.setattr(_log.Measured, "close", recording)
    return seen


async def replayed(log, start, stop, **kwargs) -> list[tuple[int, bytes]]:
    return [item async for item in _log.replay(log, start, stop, **kwargs)]


ONE_SCAN = 2**40
"""A budget no page reaches: after the first row, the rest in one scan."""


class TestEveryRowOnceInOrder:
    @pytest.mark.parametrize(("start", "stop"), [(1, 81), (7, 64), (58, 63), (61, 81)])
    @pytest.mark.parametrize("budget", [1, 150, 700])
    async def test_pages_read_what_one_scan_reads(
        self, log, pages, start, stop, budget
    ):
        """Byte for byte, across the seam between the files and the buffer.

        Falsified by reading each next page from `top + 1`: the row at every
        page boundary went missing.
        """
        whole = await replayed(log, start, stop, page_bytes=ONE_SCAN)
        assert [offset for offset, _ in whole] == list(range(start, stop))

        pages.clear()
        paged = await replayed(log, start, stop, page_bytes=budget)
        assert paged == whole
        assert len(pages) > 1, "the budget should have split the range"

    async def test_a_page_holds_its_budget(self, log, pages):
        """Cut by each row's own bytes: at most the budget, or one row.

        Falsified by cutting each page at ten times the budget.
        """
        budget = 400
        await replayed(log, 1, 81, page_bytes=budget)
        assert all(nbytes <= budget for rows, nbytes in pages if rows > 1), pages
        assert len(pages) > 5

    async def test_an_empty_range_reads_nothing(self, log):
        assert await replayed(log, 81, 81, page_bytes=150) == []


class TestTheBudgetHoldsWhateverTheRows:
    """A page is bounded by the bytes of the rows in it, not by an average."""

    async def test_rows_that_widen_do_not_widen_the_page(self, tmp_path, pages):
        """Narrow rows, then rows a hundred times wider, in one replay.

        Sized from the last page's average row, the first page to meet the
        wide rows asked for as many offsets as the narrow ones fitted, and
        held every wide row at once.

        Falsified by measuring a string as its offset alone (`width` without
        `strlen`): one page held 99 rows, 83 KB against 5 KB.
        """
        schema = _log.with_system(pa.schema([pa.field("body", pa.string(), False)]))
        handle = litelink.new(
            tmp_path,
            "widening",
            schema=schema,
            config=litelink.LogConfig(target_seal_size=4 * 1024),
        )
        with handle:
            narrow = [{"body": "n" * 20, _log.STAMP: i} for i in range(60)]
            wide = [{"body": "w" * 2_000, _log.STAMP: i} for i in range(40)]
            handle.extend(narrow + wide)
            handle.seal(flush=True)
            budget = 5_000
            got = await replayed(handle, 1, 101, page_bytes=budget)

        assert [offset for offset, _ in got] == list(range(1, 101))
        assert max(rows for rows, _nbytes in pages) > 2, "narrow pages hold many"
        assert all(nbytes <= budget for rows, nbytes in pages if rows > 1), pages

    async def test_every_type_a_schema_declares_is_measured_at_least_whole(
        self, tmp_path, pages
    ):
        """`width` errs high against the Arrow `rows` reads, at every depth.

        Nulls, empty values and widths from nothing to hundreds of bytes, in
        every column type `_schema` maps a JSON Schema to, nested in each
        other. Every page of more than one row is within its budget.

        Falsified by measuring a map by its keys alone, and separately a list
        by its offsets alone: pages of several rows over the budget came back.
        """
        handle = litelink.new(
            tmp_path,
            "typed",
            schema=TYPED,
            config=litelink.LogConfig(target_seal_size=8 * 1024),
        )
        with handle:
            handle.extend([typed(i) for i in range(150)])
            handle.seal(flush=True)
            handle.extend([typed(i) for i in range(150, 200)])
            for budget in (500, 3_000, 20_000):
                pages.clear()
                got = await replayed(handle, 1, 201, page_bytes=budget)
                assert [offset for offset, _ in got] == list(range(1, 201))
                assert len(pages) > 2
                assert all(nbytes <= budget for rows, nbytes in pages if rows > 1), (
                    budget,
                    pages,
                )

    def test_a_type_no_schema_declares_is_refused(self):
        with pytest.raises(TypeError, match="cannot measure"):
            _log.width('"d"', pa.date32())


TYPED = _log.with_system(
    to_arrow(
        {
            "type": "object",
            "properties": {
                "b": {"type": ["boolean", "null"]},
                "i": {"type": "integer", "format": "int32"},
                "f": {"type": ["number", "null"], "format": "float"},
                "s": {"type": ["string", "null"]},
                "bin": {"type": ["string", "null"], "contentEncoding": "base64"},
                "fx": {
                    "type": ["string", "null"],
                    "contentEncoding": "base64",
                    "format": "bytes4",
                },
                "st": {
                    "type": "object",
                    "properties": {
                        "a": {"type": "integer"},
                        "t": {"type": ["string", "null"]},
                    },
                    "required": ["a", "t"],
                    "additionalProperties": False,
                },
                "m": {
                    "type": ["object", "null"],
                    "additionalProperties": {
                        "type": ["array", "null"],
                        "items": {"type": "integer"},
                    },
                },
                "ls": {
                    "type": ["array", "null"],
                    "items": {
                        "type": "object",
                        "properties": {"q": {"type": ["string", "null"]}},
                        "required": ["q"],
                        "additionalProperties": False,
                    },
                },
            },
            "required": ["b", "i", "f", "s", "bin", "fx", "st", "m", "ls"],
        }
    )
)


def typed(i: int) -> dict[str, Any]:
    """A `TYPED` row whose width runs from nothing to hundreds of bytes."""
    w = (0, 1, 5, 50, 400)[i * 7 % 5]
    return {
        "b": None if i % 7 == 0 else i % 2 == 0,
        "i": i,
        "f": None if i % 5 == 0 else 1.5,
        "s": None if i % 3 == 0 else "x" * w,
        "bin": None if i % 4 == 0 else b"y" * w,
        "fx": None if i % 6 == 0 else b"abcd",
        "st": {"a": i, "t": None if i % 2 else "z" * w},
        "m": None
        if i % 8 == 0
        else {f"k{j}": None if j % 3 == 0 else list(range(j)) for j in range(w % 13)},
        "ls": None
        if i % 10 == 0
        else [{"q": None if j % 2 else "w" * j} for j in range(w % 11)],
        _log.STAMP: i,
    }


class TestFilters:
    """`where` decides; the scan's pushdown only reads less."""

    @pytest.mark.parametrize(
        "where",
        [
            {"key": "k1"},
            {"key": ["k1", "k3"]},
            {"key": "it's"},
            {"n": 70},
            {"flag": True},
            {"key": "nothing"},
            {"key": ["k0", "k1", "k2", "k3", "k4", "it's"]},
            # Not pushed, and the reason each is not: Python's `==` matches
            # where SQL's would not, or would refuse.
            {"x": 1.0},
            {"flag": 1},
            {"n": True},
            {"tag": None},
            {"tag": ["tx", None]},
            {"n": 2**70},
        ],
    )
    async def test_a_filtered_replay_sends_what_the_predicate_accepts(self, log, where):
        """The first row whatever the filter says, then exactly the matches.

        Falsified by pushing `None` down as `NULL`: `{"tag": None}` lost every
        null row, because SQL's `= NULL` matches nothing.
        """
        predicate = _filter.compile_where(where)
        start, stop = 3, 81
        got = await replayed(
            log, start, stop, where=predicate, terms=where, page_bytes=150
        )
        expected = [start] + [
            offset for offset in range(start + 1, stop) if predicate(row(offset - 1))
        ]
        assert [offset for offset, _ in got] == expected
        whole = await replayed(log, start, stop, where=predicate, page_bytes=ONE_SCAN)
        assert got == whole

    async def test_a_selective_filter_reads_wider_pages(self, log, pages):
        """A page is cut by the bytes of the rows that match, so a filter
        matching one row in five reads fewer pages than the same range
        unfiltered.

        Falsified by planning without the filter: as many pages as unfiltered.
        """
        where = {"key": "k2"}
        predicate = _filter.compile_where(where)
        await replayed(log, 1, 81, page_bytes=300)
        unfiltered = len(pages)
        pages.clear()
        await replayed(log, 1, 81, where=predicate, terms=where, page_bytes=300)
        assert len(pages) < unfiltered / 2, (len(pages), unfiltered)


class TestPushdown:
    def test_the_terms_sql_compares_as_python_does(self):
        schema = SCHEMA
        assert _log.pushdown({"key": "it's"}, schema) == "\"key\" = 'it''s'"
        assert _log.pushdown({"n": 7, "flag": False}, schema) == (
            '"n" = 7 AND "flag" = false'
        )
        assert _log.pushdown({"key": ["a", "b"]}, schema) == "\"key\" IN ('a', 'b')"

    @pytest.mark.parametrize(
        "where",
        [
            {"x": 1.0},
            {"x": 1},
            {"n": True},
            {"n": 1.0},
            {"n": "1"},
            {"n": 2**63},
            {"flag": 1},
            {"tag": None},
            {"tag": ["a", None]},
            {"tag": "nul\x00"},
            {"tag": "\ud800"},
            {"missing": "a"},
        ],
    )
    def test_a_term_sql_could_answer_differently_is_left_to_the_predicate(self, where):
        """Falsified by pushing any `int` on an integer column: `{"n": True}`
        became `"n" = True`."""
        assert _log.pushdown(where, SCHEMA) is None

    def test_a_column_name_is_quoted(self):
        schema = pa.schema([pa.field('a"b', pa.string())])
        assert _log.pushdown({'a"b': "v"}, schema) == '"a""b" = \'v\''


class TestTheLogMovingBetweenPages:
    async def test_a_floor_that_rises_between_pages_is_refused_not_skipped(
        self, log, monkeypatch
    ):
        """One scan was one snapshot; pages are not.

        The sealed files are published, then truncated away — retention's
        step — from the hook that ends the third page, between two pages where
        nothing else could land. The next page finds nothing until the buffer
        at 61. Served, that is a hole in the middle of the replay; refused,
        the subscriber holds a contiguous prefix and a 4416 naming where it
        stops.

        Falsified by making `_still_holds` return without reading the floor:
        the replay went on from 61.
        """
        log.publish(flush=True)
        close = _log.Measured.close
        closed = 0

        def truncating(self):
            nonlocal closed
            close(self)
            closed += 1
            if closed == 3:
                assert log.truncate(below=SEALED + 1) == SEALED + 1

        monkeypatch.setattr(_log.Measured, "close", truncating)
        got: list[int] = []
        with pytest.raises(streamcast.NotReplayable) as raised:
            async for offset, _frame in _log.replay(log, 1, 81, page_bytes=150):
                got.append(offset)

        assert closed > 3, "the truncation landed between pages"
        assert got == list(range(1, len(got) + 1)), "a hole in what was sent"
        assert got, "rows were sent before the floor moved"
        assert raised.value.why == "evicted"
        assert raised.value.fields == {"offset": len(got) + 1, "earliest": SEALED + 1}

    @pytest.mark.parametrize(("planned", "returns"), [(42, "from 47"), (32, "none")])
    async def test_a_floor_raised_under_a_plan_is_refused_before_its_rows(
        self, log, monkeypatch, planned, returns
    ):
        """A plan is a read of its own, and the floor is checked after it.

        Plans of ten offsets, and the sealed files truncated to 47 just
        before the plan from `planned` reads. From 42 the plan finds rows
        from 47 up; from 32 it finds none, and the next row is 47. Either
        way the rows in between were taken after the last page, and the
        replay stops at the plan's low with nothing above it sent.

        Falsified by dropping the check after a plan whose first row is above
        its low (from 42: the replay went on to 47 after 41), and
        separately the check after an empty plan (from 32: to 47 after 31).
        """
        monkeypatch.setattr(_log, "PLAN_OFFSETS", 10)
        log.publish(flush=True)
        plan = _log._plan
        lows: list[int] = []

        def truncating(handle, low, top, *args):
            lows.append(low)
            if low == planned:
                assert handle.truncate(below=SEALED) == 47

            return plan(handle, low, top, *args)

        monkeypatch.setattr(_log, "_plan", truncating)
        got: list[int] = []
        with pytest.raises(streamcast.NotReplayable) as raised:
            async for offset, _frame in _log.replay(log, 1, 81):
                got.append(offset)

        assert planned in lows, lows
        assert got == list(range(1, planned)), returns
        assert raised.value.why == "evicted"
        assert raised.value.fields == {"offset": planned, "earliest": 47}

    async def test_a_floor_raised_into_the_next_page_sends_nothing_above_it(
        self, log, monkeypatch
    ):
        """The page that comes back short is checked BEFORE any row of it is sent.

        The sealed files are published and truncated from the hook that ends
        the second page — whole files only, so to 47 — a floor strictly inside
        the third page: that page
        returns rows, from the new floor up, and the rows below it are gone.
        Served through `serve_subscriber`, the subscriber holds the prefix it
        had and a 4416 naming where it ends, and is never sent an offset above
        the hole.

        Falsified by checking the floor after the page's rows are yielded, as
        the first paged replay did: the subscriber was sent 47-63 and then
        refused, so a cursor stood at 63 with 31-46 skipped for good.
        """
        monkeypatch.setattr(_log, "REPLAY_PAGE_BYTES", 1500)
        log.publish(flush=True)
        scans: list[tuple[int, int]] = []
        scan, close = _log.Measured.scan, _log.Measured.close
        floor: int | None = None

        def recording(self, **kwargs):
            scans.append((kwargs["start_offset"], kwargs["end_offset"]))
            return scan(self, **kwargs)

        def truncating(self):
            nonlocal floor
            close(self)
            if len(scans) == 2:
                floor = log.truncate(below=SEALED)

        monkeypatch.setattr(_log.Measured, "scan", recording)
        monkeypatch.setattr(_log.Measured, "close", truncating)
        stream = streamcast.StreamHandle("pages", log=log)
        peer = _Peer(last=80)
        try:
            with pytest.raises(streamcast.NotReplayable) as raised:
                await stream.serve_subscriber(peer, 1)
        finally:
            await stream.aclose()

        assert floor is not None, "the truncation ran between pages"
        low, top = scans[2]
        assert low < floor < top, ("the floor landed inside the next page", scans)
        sent = peer.offsets()
        assert sent == list(range(1, len(sent) + 1)), "a hole in what was sent"
        assert sent[-1] < floor, "sent rows above the hole"
        assert raised.value.why == "evicted"
        assert raised.value.fields == {"offset": len(sent) + 1, "earliest": floor}


class TestACallersColumnNamedN:
    """A count or a minimum is selected under a name no caller's column has.

    litelink casts each result column to the log's column of the same name,
    so a query that aliased its answer `n` had it cast to the caller's `n`.
    """

    @pytest.fixture
    def flagged(self, tmp_path) -> Iterator[WriteHandle]:
        """Offsets 1-30, with a boolean column `n` that is never null."""
        schema = _log.with_system(pa.schema([pa.field("n", pa.bool_(), False)]))
        handle = litelink.new(tmp_path, "flagged", schema=schema)
        with handle:
            handle.extend([{"n": i % 2 == 0, _log.STAMP: i} for i in range(30)])
            yield handle

    def test_rows_from_counts_past_a_boolean_n(self, flagged):
        """Falsified by selecting `count(*) AS n`: every count became 1."""
        assert _log.rows_from(flagged, 1) == 30
        assert _log.rows_from(flagged, 26) == 5

    async def test_max_replay_refuses_past_a_boolean_n(self, flagged):
        """Falsified by selecting `count(*) AS n`: the subscribe was admitted
        and replayed all 30 rows past a bound of 10."""
        stream = streamcast.StreamHandle("flagged", log=flagged, max_replay=10)
        peer = _Peer(last=30)
        try:
            # 30 offsets behind is past the bound, so `_resolve` asks
            # `rows_from` how many rows that is before it refuses.
            with pytest.raises(streamcast.NotReplayable) as raised:
                await stream.serve_subscriber(peer, 1)
        finally:
            await stream.aclose()

        assert raised.value.why == "too_old"
        assert raised.value.fields["behind"] == 30
        assert peer.offsets() == []

    def test_the_next_row_is_found_past_a_boolean_n(self, flagged):
        """Falsified by selecting `min(...) AS n`: offset 5 came back as 1."""
        assert _log._next_offset(flagged, 5, 31, None, False) == 5

    def test_an_empty_range_has_no_next_row_past_a_non_null_n(self, log):
        """`SCHEMA`'s `n` is a non-nullable int64.

        Falsified by selecting `min(...) AS n`: the NULL minimum of an empty
        range was refused by the cast to the non-nullable `n`.
        """
        assert _log._next_offset(log, 81, 2**40, None, False) is None
        assert _log._next_offset(log, 5, 81, '"n" = 70', False) == 71


class _Peer:
    """A subscriber's connection, recorded rather than sent.

    `last` ends it once the data frame at that offset is sent, so a replay
    that skipped rows ends rather than waiting for them. `leave_at` ends it
    from inside the send of that frame, as a socket that has gone does: the
    send raises.
    """

    def __init__(
        self, on_frame=None, *, last: int | None = None, leave_at: int | None = None
    ) -> None:
        self.frames: list[str | bytes] = []
        self.ended = asyncio.Event()
        self._on_frame = on_frame
        self._last = last
        self._leave_at = leave_at

    async def send(self, message, /, *, text=None) -> None:
        if self._leave_at is not None and len(self.frames) + 1 == self._leave_at:
            self.ended.set()
            raise ConnectionClosedOK(Close(1000, ""), Close(1000, ""), True)

        self.frames.append(message)
        if not isinstance(message, bytes):
            return

        offset = decode(message)[0]
        if self._on_frame is not None:
            await self._on_frame(offset)

        if self._last is not None and offset is not None and offset >= self._last:
            self.ended.set()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.ended.set()

    async def wait_closed(self) -> None:
        await self.ended.wait()

    def __aiter__(self):
        raise NotImplementedError

    def offsets(self) -> list[int | None]:
        return [decode(frame)[0] for frame in self.frames if isinstance(frame, bytes)]


class TestAServedReplay:
    async def test_live_rows_sent_mid_replay_follow_it_with_no_gap(
        self, log, monkeypatch
    ):
        """The handover, with the replay in pages.

        Five rows are committed from inside the subscriber's own send of
        offset 30, so they land mid-replay, above the frontier it was attached
        at. They arrive once each, after the replay.

        Falsified by starting each next page one offset late (`top + 1`):
        the row at every page boundary went missing, from offset 2 on.
        """
        monkeypatch.setattr(_log, "REPLAY_PAGE_BYTES", 150)
        stream = streamcast.StreamHandle("pages", log=log)

        published = False

        async def publish_at_30(offset: int) -> None:
            nonlocal published
            if offset >= 30 and not published:
                published = True
                await stream.send_many([row(i) for i in range(80, 85)])

        peer = _Peer(publish_at_30, last=85)
        try:
            await stream.serve_subscriber(peer, 1)
        finally:
            await stream.aclose()

        assert peer.offsets() == list(range(1, 86))

    async def test_a_subscriber_that_leaves_mid_replay_closes_every_page(
        self, log, monkeypatch
    ):
        """Every scan a replay opens is closed when the subscriber goes.

        It leaves 25 rows into an 80-row replay read in pages of a few rows,
        so the replay is suspended inside a page.

        Falsified by dropping the `aclosing` around the page in `_paged`: the
        open page's scan was never closed. And by dropping it around the rest
        of the replay in `_stream._prepend`: the scan was closed only once the
        abandoned generator was finalized, after the subscriber had gone,
        which CI's runners lost the race to.
        """
        monkeypatch.setattr(_log, "REPLAY_PAGE_BYTES", 150)
        opened: list[Any] = []
        closed: list[Any] = []
        scan, close = _log.Measured.scan, _log.Measured.close

        def opening(self, **kwargs):
            opened.append(self)
            return scan(self, **kwargs)

        def closing(self):
            closed.append(self)
            close(self)

        monkeypatch.setattr(_log.Measured, "scan", opening)
        monkeypatch.setattr(_log.Measured, "close", closing)
        stream = streamcast.StreamHandle("pages", log=log)
        peer = _Peer(leave_at=27)
        try:
            with pytest.raises(ConnectionClosedOK):
                await stream.serve_subscriber(peer, 1)

            assert stream.subscribers == 0
            # Before anything else yields to the loop: closed by the
            # subscriber's own end, not later by the generator's finalizer.
            assert closed == opened
        finally:
            await stream.aclose()

        assert peer.offsets() == list(range(1, 26))
        assert len(opened) > 3
        assert closed == opened
