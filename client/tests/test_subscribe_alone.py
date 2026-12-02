"""Subscription queries and replay refusals work in a client-only install."""

import pytest
import streamcast_client
from streamcast_client._protocol import greeting, parse_subscribe, refusal
from websockets.asyncio.server import serve


async def test_subscribe_sends_offset_filter_and_header():
    requests = []

    async def peer(connection):
        requests.append(connection.request)
        await connection.send(
            greeting(
                stream="trades",
                end_offset=42,
                replay=(9, 41),
                durable=True,
            )
        )
        await connection.wait_closed()

    async with serve(peer, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with streamcast_client.connect(
            f"ws://127.0.0.1:{port}/trades",
            offset=9,
            where={"side": 1},
            additional_headers={"Authorization": "test-token"},
        ) as sub:
            assert sub.info.end_offset == 42

    request = requests[0]
    assert parse_subscribe(request.path) == ("trades", 9, {"side": 1})
    assert request.headers["Authorization"] == "test-token"


@pytest.mark.parametrize(
    "why, fields",
    [
        ("evicted", {"offset": 9, "earliest": 20}),
        ("too_old", {"offset": 9, "max_replay": 10}),
    ],
)
async def test_a_refused_replay_keeps_why_and_fields(why, fields):
    async def peer(connection):
        await connection.close(4416, refusal("not_replayable", why=why, **fields))

    async with serve(peer, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        with pytest.raises(streamcast_client.NotReplayable) as refused:
            await streamcast_client.connect(f"ws://127.0.0.1:{port}/trades", offset=9)

    assert refused.value.why == why
    assert refused.value.fields == fields
