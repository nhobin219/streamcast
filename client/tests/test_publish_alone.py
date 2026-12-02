"""A real socket peer exercises the installed client without broker imports."""

import pytest
import streamcast_client
from streamcast_client._protocol import (
    decode_publish,
    greeting,
    publish_ack,
    refusal,
)
from websockets.asyncio.server import serve


async def test_publish_encodes_binary_and_resolves_the_ack():
    received = []

    async def peer(connection):
        await connection.send(
            greeting(
                stream="trades",
                end_offset=12,
                replay=None,
                durable=True,
                schema={
                    "properties": {
                        "data": {"type": "string", "contentEncoding": "base16"}
                    },
                    "required": ["data"],
                },
            )
        )
        received.append(decode_publish(await connection.recv()))
        await connection.send(publish_ack([12]))
        await connection.wait_closed()

    async with serve(peer, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with streamcast_client.publish(
            f"ws://127.0.0.1:{port}/trades"
        ) as producer:
            assert await producer.send({"data": b"\xab\xcd"}) == 12

    assert received == [{"data": "abcd"}]


async def test_a_missing_stream_raises_stream_not_found():
    async def peer(connection):
        await connection.close(4404, refusal("not_found", stream="missing"))

    async with serve(peer, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        with pytest.raises(streamcast_client.StreamNotFound):
            await streamcast_client.publish(f"ws://127.0.0.1:{port}/missing")
