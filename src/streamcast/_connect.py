"""The full subscriber factory: archive recovery and a remote cursor.

Storage collaborators are built here, so the socket connector never imports
archive readers or their dependencies. Construction performs no I/O.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, overload

from litelink import S3Options
from streamcast_client._client import _UNSET, Connector, Control, Item, Row
from streamcast_client._cursor import Cursor

from streamcast._catchup import CATCH_UP_RETRIES, CatchUp
from streamcast._limits import PAGE_BYTES, PAGE_ROWS, pages
from streamcast._published import check_memory_limit
from streamcast._remote import UPLOAD_EVERY, RemoteCursor

if TYPE_CHECKING:
    from collections.abc import Collection
    from os import PathLike

    from streamcast_client._filter import Where
    from streamcast_client._protocol import ControlKind


class connect(Connector[Item]):  # noqa: N801 — mirrors `websockets.connect`
    """Open a subscription. Awaitable, and an async context manager.

        async with streamcast.connect(uri, offset=123) as stream: ...
        stream = await streamcast.connect(uri)

    `offset` is the resume point: absent for live-only, `streamcast.EARLIEST`
    for everything the stream still holds, or an offset to resume from
    inclusive. It is refused rather than ignored when the server cannot serve
    it — see `NotReplayable`, which says which reason it is.

    **`cursor=path` keeps the resume point on disk**, which is the loop every
    consumer otherwise writes by hand. The file holds the last offset finished
    with; the subscription resumes one above it and saves as it goes.

        async with streamcast.connect(uri, cursor=".trades.offset") as sub:
            async for offset, ts, msg in sub:
                handle(msg)

    That is the whole recovery story — stop the consumer, start it again, and
    it picks up where it stopped. `offset` still wins if given, including
    `offset=None` for "ignore the file, take the live stream", which is why
    its default is a sentinel rather than None.

    **The cursor lags on purpose.** It advances when you ask for the NEXT
    message, is throttled to once a second, and is not saved at all if the
    block exits with an exception — so a crash re-delivers rather than skips.
    `Subscription.commit()` forces it for a consumer that batches or whose
    work is not idempotent. See `_cursor`.

    **`cursor_uri` ships that cursor to object storage**, so a consumer can
    resume on a different box after losing this one:

        streamcast.connect(uri, cursor=".trades.offset",
                           cursor_uri="s3://streamcast/consumer1/stream.offset")

    A daemon thread uploads it every `upload_every` seconds; credentials
    resolve from the environment and `s3_options=S3Options(...)` overrides them, the
    same way litelink does it. On connect the LOCAL cursor wins and the remote
    is read only when there is no local one — the disaster-recovery case, and
    the only one where a copy that lags should decide. See `_remote` for what
    this deliberately does not solve.

    **`catch_up=True` handles having been down too long.** A consumer that
    falls past the server's `max_replay` is refused — the rows are in the
    stream's published tables, not gone — and this reads the gap from there
    with `StreamHandle.snapshot`, then picks the socket up where they ended:

        streamcast.connect(uri, cursor=".trades.offset", catch_up=True)

    Nothing is connected while the tables are read, because a subscriber that
    holds a socket through a long catch-up is dropped for falling behind. It
    loops, bounded by `catch_up_retries` (3), for a server that moves on while
    the gap is being read. It reads the gap a page to a query, each page at
    most `page_bytes` of Arrow (`PAGE_BYTES`, litelink's row group) and, if
    set, `page_rows` rows; both None reads it in one query. `memory_limit`
    caps the DuckDB database the gap is read through (`"1GB"`), as
    `StreamHandle.snapshot` takes it; DuckDB's default is 80% of what the process may
    use, so a consumer that catches up beside other work leaves room for it
    here, and it means nothing without `catch_up=True`. `metadata=` overrides which metadata file to read —
    otherwise it is the greeting's — and `s3_options=` the credentials. A stream that
    cannot be read raises `CatchUpUnavailable` HERE, at `connect`, with a
    message naming what was tried and what to change. See `_catchup`.

    **`control=` adds the server's control frames, in order with the rows,**
    for the kinds named: `{"replay_end"}` yields one `ReplayEnd` between the
    replay and the first live row. The element type is then
    `Row | Control`, and `Subscription.control_kinds` says which kinds this
    broker sends — empty from a broker that predates them. Under
    `catch_up=True` the rows from the published tables come first, then the
    server's replay, then the mark with the live connection's `end_offset`.

    Every other keyword goes to `websockets.connect` unchanged. `compression`
    defaults to None for the same reason the broker is run with uvicorn's
    `ws_per_message_deflate=False`.
    """

    __slots__ = ()

    @overload
    def __init__(
        self: connect[Row],
        uri: str,
        *,
        offset: int | None | object = ...,
        cursor: str | PathLike[str] | None = ...,
        cursor_uri: str | None = ...,
        s3_options: S3Options | None = ...,
        upload_every: float = ...,
        where: Where | None = ...,
        catch_up: bool = ...,
        catch_up_retries: int = ...,
        page_bytes: int | None = ...,
        page_rows: int | None = ...,
        memory_limit: str | None = ...,
        metadata: str | None = ...,
        control: None = None,
        compression: str | None = ...,
        **kwargs: Any,
    ) -> None: ...

    @overload
    def __init__(
        self: connect[Row | Control],
        uri: str,
        *,
        offset: int | None | object = ...,
        cursor: str | PathLike[str] | None = ...,
        cursor_uri: str | None = ...,
        s3_options: S3Options | None = ...,
        upload_every: float = ...,
        where: Where | None = ...,
        catch_up: bool = ...,
        catch_up_retries: int = ...,
        page_bytes: int | None = ...,
        page_rows: int | None = ...,
        memory_limit: str | None = ...,
        metadata: str | None = ...,
        control: Collection[ControlKind],
        compression: str | None = ...,
        **kwargs: Any,
    ) -> None: ...

    def __init__(
        self,
        uri: str,
        *,
        offset: int | None | object = _UNSET,
        cursor: str | PathLike[str] | None = None,
        cursor_uri: str | None = None,
        s3_options: S3Options | None = None,
        upload_every: float = UPLOAD_EVERY,
        where: Where | None = None,
        catch_up: bool = False,
        catch_up_retries: int = CATCH_UP_RETRIES,
        page_bytes: int | None = PAGE_BYTES,
        page_rows: int | None = PAGE_ROWS,
        memory_limit: str | None = None,
        metadata: str | None = None,
        control: Collection[ControlKind] | None = None,
        compression: str | None = None,
        **kwargs: Any,
    ) -> None:
        pages(page_bytes, page_rows)
        if memory_limit is not None:
            check_memory_limit(memory_limit)

        local = Cursor(cursor) if cursor is not None else None
        mirror = None
        if cursor_uri is not None:
            if local is None:
                msg = "cursor_uri needs a cursor= to ship; it is a copy of one"
                raise ValueError(msg)

            mirror = RemoteCursor(
                local, cursor_uri, s3_options=s3_options, upload_every=upload_every
            )

        recovery = (
            CatchUp(
                s3_options=s3_options,
                retries=catch_up_retries,
                where=where,
                page_bytes=page_bytes,
                page_rows=page_rows,
                memory_limit=memory_limit,
                metadata=metadata,
            )
            if catch_up
            else None
        )
        super().__init__(
            uri,
            offset=offset,
            cursor=local,
            where=where,
            recovery=recovery,
            mirror=mirror,
            control=control,
            compression=compression,
            **kwargs,
        )


__all__ = ["connect"]
