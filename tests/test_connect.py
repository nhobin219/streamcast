"""The full subscription factory preserves its call contract at the seam."""

from __future__ import annotations

import inspect

import pytest
from streamcast_client import _client

import streamcast
from streamcast._catchup import CATCH_UP_RETRIES
from streamcast._limits import PAGE_BYTES, PAGE_ROWS
from streamcast._remote import UPLOAD_EVERY


def test_full_connect_keeps_every_keyword_and_default():
    parameters = inspect.signature(streamcast.connect).parameters
    assert list(parameters) == [
        "uri",
        "offset",
        "cursor",
        "cursor_uri",
        "s3_options",
        "upload_every",
        "where",
        "catch_up",
        "catch_up_retries",
        "page_bytes",
        "page_rows",
        "memory_limit",
        "metadata",
        "control",
        "compression",
        "kwargs",
    ]
    assert parameters["uri"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert parameters["uri"].default is inspect.Parameter.empty
    assert parameters["kwargs"].kind is inspect.Parameter.VAR_KEYWORD
    expected = {
        "offset": _client._UNSET,
        "cursor": None,
        "cursor_uri": None,
        "s3_options": None,
        "upload_every": UPLOAD_EVERY,
        "where": None,
        "catch_up": False,
        "catch_up_retries": CATCH_UP_RETRIES,
        "page_bytes": PAGE_BYTES,
        "page_rows": PAGE_ROWS,
        "memory_limit": None,
        "metadata": None,
        "control": None,
        "compression": None,
    }
    for name, default in expected.items():
        assert parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
        assert parameters[name].default == default, name


@pytest.mark.parametrize("catch_up", [False, True])
def test_zero_page_bytes_is_refused_at_the_call(catch_up):
    with pytest.raises(ValueError, match="page_bytes=0.*at least 1"):
        streamcast.connect("ws://127.0.0.1:1/t", catch_up=catch_up, page_bytes=0)


def test_a_remote_cursor_requires_a_local_cursor_at_the_call():
    with pytest.raises(ValueError, match="cursor_uri needs a cursor="):
        streamcast.connect("ws://127.0.0.1:1/t", cursor_uri="s3://bucket/cursor")


@pytest.mark.parametrize("catch_up", [False, True])
async def test_an_unrecoverable_refusal_is_preserved(serve, catch_up):
    stream = streamcast.StreamHandle(name="t")
    async with serve(stream) as uri:
        with pytest.raises(streamcast.NotReplayable) as caught:
            await streamcast.connect(uri, offset=1, catch_up=catch_up)

    assert caught.value.why == "not_durable"


async def test_the_light_connector_raises_a_refused_replay(serve):
    stream = streamcast.StreamHandle(name="t")
    async with serve(stream) as uri:
        with pytest.raises(streamcast.NotReplayable) as caught:
            await _client.connect(uri, offset=1)

    assert caught.value.why == "not_durable"


@pytest.mark.parametrize(
    "keyword",
    [
        "catch_up",
        "catch_up_retries",
        "cursor_uri",
        "s3_options",
        "upload_every",
        "memory_limit",
        "metadata",
        "page_bytes",
        "page_rows",
    ],
)
def test_the_light_connector_refuses_archive_keywords_at_the_call(keyword):
    with pytest.raises(TypeError, match=keyword):
        _client.connect("ws://127.0.0.1:1/t", **{keyword: None})
