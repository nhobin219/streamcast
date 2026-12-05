"""`connect` types its items by `control=`: `Row` without it, `Row | Control`
with it, on both clients.

The checks are `assert_type` calls the type checker reads and the test runs
it on, so the overloads are held by the suite as well as by `just
typecheck`. Nothing here executes the calls.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import assert_type

import streamcast_client
from streamcast_client._client import Row

import streamcast


async def _items(uri: str) -> None:  # pragma: no cover — read by the checker only
    async with streamcast_client.connect(uri) as plain:
        assert_type(await plain.recv(), Row)
        assert_type(await plain.recv_many(), list[Row])
        async for item in plain:
            assert_type(item, Row)

    async with streamcast_client.connect(uri, control={"replay_end"}) as marked:
        assert_type(await marked.recv(), Row | streamcast_client.Control)
        async for batch in marked.batches():
            assert_type(batch, list[Row | streamcast_client.Control])

    async with streamcast.connect(uri, cursor="c") as full:
        assert_type(await full.recv(), Row)

    async with streamcast.connect(uri, catch_up=True, control={"replay_end"}) as both:
        async for item in both:
            assert_type(item, Row | streamcast.Control)


def test_connect_types_its_items_by_control():
    """Falsified by giving the light `connect`'s no-`control=` overload the
    `Row | Control` return, and separately the full one's: the checker
    reported each `assert_type` that no longer held."""
    ty = Path(sys.executable).with_name("ty")
    assert ty.exists(), f"ty is a dev dependency, and is not at {ty}"
    done = subprocess.run(
        [str(ty), "check", "--no-progress", __file__],
        capture_output=True,
        text=True,
        cwd=Path(__file__).resolve().parent.parent,
        timeout=60,
    )
    assert done.returncode == 0, done.stdout[-4000:] + done.stderr[-2000:]
