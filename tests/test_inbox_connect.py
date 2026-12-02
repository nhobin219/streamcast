"""The database receiver retains the full subscriber's recovery options."""

from __future__ import annotations

import inspect
from unittest.mock import Mock

import pytest
from streamcast_client import _client

import streamcast
from streamcast import _connect
from streamcast._catchup import CATCH_UP_RETRIES, CatchUp
from streamcast._limits import PAGE_BYTES, PAGE_ROWS
from streamcast._remote import UPLOAD_EVERY, RemoteCursor

from .conftest import trade


@pytest.mark.parametrize("recover", [False, True])
@pytest.mark.parametrize(
    "budgets",
    [{}, {"page_bytes": 128, "page_rows": 7}, {"page_bytes": None, "page_rows": None}],
)
async def test_inbox_keeps_full_connect_options(
    serve, log, tmp_path, monkeypatch, recover, budgets
):
    """Deliver a live row as well as checking options at both capability seams.

    A receiver that accepts but drops an option must fail too; the row is
    inside the replay window, so delivery alone cannot establish forwarding.
    """
    recovery = Mock(wraps=CatchUp)
    monkeypatch.setattr(_connect, "CatchUp", recovery)
    remote = Mock(spec=RemoteCursor)
    remote.load.return_value = None
    mirror = Mock(return_value=remote)
    monkeypatch.setattr(_connect, "RemoteCursor", mirror)
    opened = []
    websocket = _client._ws_connect

    async def connecting(uri, **kwargs):
        opened.append(kwargs)
        return await websocket(uri, **kwargs)

    monkeypatch.setattr(_client, "_ws_connect", connecting)
    path = tmp_path / "consumer.offset"
    s3 = streamcast.S3Options(region="us-east-1")
    # Omitting these keywords exercises the public defaults, not explicit copies.
    options = {"catch_up": True, "catch_up_retries": 5} if recover else {}
    assert inspect.signature(streamcast.inbox).parameters["catch_up"].default is False
    stream = streamcast.StreamHandle("trades", log=log)
    store = await streamcast.SqliteStore.open(tmp_path / "inbox.db")
    try:
        async with (
            serve(stream) as uri,
            streamcast.inbox(
                uri,
                subscriber="s",
                store=store,
                cursor=path,
                cursor_uri="s3://bucket/consumer.offset",
                s3_options=s3,
                memory_limit="77MB",
                metadata="file:///unused.metadata.json",
                additional_headers={"X-Consumer": "inbox-test"},
                **options,
                **budgets,
            ) as sub,
        ):
            await stream.send(trade(0))
            offset, _ts, row, tx = await sub.recv()
            assert offset == 1
            assert row["price"] == trade(0)["price"]
            assert tx.store is store

    finally:
        await store.close()

    if recover:
        recovery.assert_called_once_with(
            s3_options=s3,
            retries=5,
            where=None,
            page_bytes=budgets.get("page_bytes", PAGE_BYTES),
            page_rows=budgets.get("page_rows", PAGE_ROWS),
            memory_limit="77MB",
            metadata="file:///unused.metadata.json",
        )

    else:
        recovery.assert_not_called()

    mirror.assert_called_once()
    args, kwargs = mirror.call_args
    assert args[0].path == path
    assert args[1] == "s3://bucket/consumer.offset"
    assert kwargs == {"s3_options": s3, "upload_every": UPLOAD_EVERY}
    remote.load.assert_called_once_with()
    remote.start.assert_called_once_with()
    assert opened == [
        {"compression": None, "additional_headers": {"X-Consumer": "inbox-test"}}
    ]


@pytest.mark.parametrize("catch_up", [False, True])
@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"page_bytes": 0}, "page_bytes=0.*at least 1"),
        ({"page_rows": -1}, "page_rows=-1.*at least 1"),
        ({"page_rows": True}, "page_rows=True.*at least 1"),
        ({"memory_limit": "invalid"}, "memory_limit"),
        ({"cursor_uri": "s3://bucket/cursor"}, "cursor_uri needs a cursor="),
    ],
)
async def test_inbox_validates_full_connect_options_on_entry(
    tmp_path, catch_up, options, message
):
    store = await streamcast.SqliteStore.open(tmp_path / "inbox.db")
    try:
        with pytest.raises(ValueError, match=message):
            async with streamcast.inbox(
                "ws://127.0.0.1:1/trades",
                subscriber="s",
                store=store,
                catch_up=catch_up,
                **options,
            ):
                pytest.fail("invalid options reached a subscription")

    finally:
        await store.close()


async def test_inbox_uses_default_catch_up_settings(serve, log, tmp_path, monkeypatch):
    recovery = Mock(wraps=CatchUp)
    monkeypatch.setattr(_connect, "CatchUp", recovery)
    store = await streamcast.SqliteStore.open(tmp_path / "inbox.db")
    try:
        async with (
            serve(streamcast.StreamHandle("trades", log=log)) as uri,
            streamcast.inbox(uri, subscriber="s", store=store, catch_up=True),
        ):
            pass

    finally:
        await store.close()

    recovery.assert_called_once_with(
        s3_options=None,
        retries=CATCH_UP_RETRIES,
        where=None,
        page_bytes=PAGE_BYTES,
        page_rows=PAGE_ROWS,
        memory_limit=None,
        metadata=None,
    )
