"""This build against the last releases, client to server and server to client.

Each older end is the real release from PyPI, installed into a virtualenv of
its own beside this checkout, not a fixture of its frames: what a deployment
that upgrades one process at a time runs is a mix of real releases, and a
fixture would only ever agree with this tree's idea of them. Each end has
the litelink its own release resolves, as a box that installs it does: a
release caps litelink's minor, so the ends of a pair can be on different
litelink minors, and a snapshot then reads files the other one wrote.

Every pair runs `tests/interop_peer.py` on both ends, the server in one
process and the client in another: the client publishes, subscribes from
`EARLIEST`, and opens `StreamHandle.snapshot` on the metadata URI its greeting
named, once alone and once with the broker's tail. The server has sealed and
published rows before the client connects, so the snapshot reads the files
the other version wrote, not only rows over the socket.

Installing a release needs uv and its cache, or the network. Without either
the tier SKIPS, which `STREAMCAST_REQUIRE_INTEROP` turns into a failure and
lets the install reach PyPI: CI sets it, as it sets `STREAMCAST_REQUIRE_S3`.
"""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

import pytest
from streamcast_client import _protocol

import streamcast

from . import interop_peer
from .hosting import serve_streams

PEER = Path(__file__).resolve().parent / "interop_peer.py"

RELEASES = (
    "0.19.0",
    "0.20.1",
    "0.21.1",
    "0.22.0",
    "0.27.0",
    "0.30.1",
    "0.30.2",
    "0.30.3",
    "0.31.0",
)
"""Releases this build may meet during a rolling upgrade (CHANGELOG, 0.20.1).

0.20.0 is not here: it reads only protocol 5, so it refuses this build's
server as it refuses a 0.19 one, and it was yanked for that (#135).
"""

SENT = 3
SEALED = 2  # interop_peer.SEALED; the peer is not importable under `-I`.

pytestmark = [pytest.mark.interop, pytest.mark.timeout(180)]


def _install(version: str, venv: Path) -> str | None:
    """A virtualenv with streamcast `version` and the litelink it resolves, or
    why there is none."""
    uv = shutil.which("uv")
    if uv is None:
        return "uv is not installed"

    python = venv / "bin" / "python"
    subprocess.run(
        [uv, "venv", "-q", "--python", sys.executable, str(venv)],
        check=True,
        capture_output=True,
    )
    pins = [f"streamcast=={version}", "uvicorn>=0.54"]
    offline = not os.environ.get("STREAMCAST_REQUIRE_INTEROP")
    done = subprocess.run(
        [uv, "pip", "install", "-q", "--python", str(python), *pins]
        + (["--offline"] if offline else []),
        capture_output=True,
        text=True,
    )
    if done.returncode != 0:
        return f"cannot install streamcast {version}: {done.stderr.strip()[-400:]}"

    return None


@pytest.fixture(scope="session", params=RELEASES)
def release(request, tmp_path_factory) -> tuple[str, str]:
    """`(version, python)` for one released streamcast, or a skip — a failure
    in CI."""
    version = request.param
    venv = tmp_path_factory.mktemp(f"streamcast-{version}")
    reason = _install(version, venv)
    if reason is not None:
        if os.environ.get("STREAMCAST_REQUIRE_INTEROP"):
            pytest.fail(f"{reason}, and STREAMCAST_REQUIRE_INTEROP is set")

        pytest.skip(f"{reason} (set STREAMCAST_REQUIRE_INTEROP to fetch it)")

    return version, str(venv / "bin" / "python")


def pair(server: str, client: str, root: Path) -> dict:
    """Serve with one interpreter, run the client with the other, and return
    the client's report."""
    process = subprocess.Popen(
        [server, "-I", str(PEER), "server", str(root)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout is not None
        uri = process.stdout.readline().strip()
        if not uri:
            process.kill()
            _, err = process.communicate()
            pytest.fail(f"the server did not start:\n{err[-2000:]}")

        done = subprocess.run(
            [client, "-I", str(PEER), "client", uri, str(SENT)],
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert done.returncode == 0, done.stderr[-2000:]
        report = json.loads(done.stdout)
    finally:
        # Closing stdin is the server's signal to stop.
        _, err = process.communicate(timeout=60)

    assert process.returncode == 0, err[-2000:]
    return report


SEALED_ROWS = [1_790_038_800_000_000 - i for i in range(SEALED, 0, -1)]
SENT_ROWS = [1_790_038_800_000_000 + i for i in range(SENT)]


def assert_works(report: dict, *, client: str, before: Sequence[int] = ()) -> None:
    """Publish, subscribe and both snapshots succeeded, and each read every row.

    `before` is the `event_ts` of every row the stream held when this run's
    server started, which its seal published along with its own.
    """
    assert "failed" not in report, report["failed"]
    assert report["version"] == client
    held = [*before, *SEALED_ROWS]
    assert report["published"] == list(range(len(held) + 1, len(held) + SENT + 1))
    assert report["received"] == [
        [offset, ts] for offset, ts in enumerate(held + SENT_ROWS, start=1)
    ]
    assert report["snapshot"] == held
    assert report["snapshot_latest"] == held + SENT_ROWS


THIS = importlib.metadata.version("streamcast")


def registry_peer(python: str, phase: str, root: Path) -> dict:
    peer = PEER.with_name("registry_interop_peer.py")
    done = subprocess.run(
        [python, "-I", str(peer), phase, str(root)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    return json.loads(done.stdout)


@pytest.mark.parametrize("release", ["0.27.0", "0.27.1"], indirect=True)
def test_registry_pending_target_requires_upgrade_and_recovers(release, tmp_path):
    version, python = release
    written = registry_peer(python, "write", tmp_path)
    refused = registry_peer(sys.executable, "probe", tmp_path)
    assert refused["registry_error"] == "registry version 3: run upgrade_registry"
    assert registry_peer(sys.executable, "upgrade", tmp_path)["upgraded"] is True
    read = registry_peer(sys.executable, "read", tmp_path)
    assert written["version"] == version
    assert read["version"] == THIS
    assert read["default_maintenance"] is True
    assert read["record"] == written["record"]
    assert read["collection"] == written["collection"] == 1
    record = written["record"]
    assert record["revision"] == 1
    assert record["pending"]["kind"] == "definition"
    assert record["pending"]["status"] == "accepted"
    assert "maintenance" not in record["stream"]["spec"]
    assert "maintenance" not in record["pending"]["target"]["spec"]
    recovered = registry_peer(sys.executable, "recover", tmp_path)
    assert recovered["rows"] == 2
    assert recovered["record"]["pending"] is None
    assert recovered["record"]["revision"] == 1
    assert "maintenance" not in recovered["record"]["stream"]["spec"]
    assert registry_peer(python, "probe", tmp_path)["registry_error"] == (
        "registry identity mismatch"
    )


@pytest.mark.parametrize("release", ["0.27.0", "0.27.1"], indirect=True)
def test_027_refuses_v4_registry_written_by_this_build(release, tmp_path):
    _version, python = release
    written = registry_peer(sys.executable, "write", tmp_path)
    assert written["default_maintenance"] is True
    assert registry_peer(python, "probe", tmp_path)["registry_error"] == (
        "registry identity mismatch"
    )
    read = registry_peer(sys.executable, "read", tmp_path)
    assert read["record"] == written["record"]
    assert read["collection"] == written["collection"]
    recovered = registry_peer(sys.executable, "recover", tmp_path)
    assert recovered["rows"] == 2
    assert recovered["record"]["pending"] is None


class TestThisClient:
    def test_it_reads_an_older_server(self, release, tmp_path):
        version, python = release
        report = pair(python, sys.executable, tmp_path / "data")

        assert_works(report, client=THIS)
        # Both releases serve protocol 4 with the hint beside the plain copy,
        # and this client opens the hint.
        assert report["greeting_version"] == 4
        assert report["metadata"].endswith("/trades.metadata/version-hint.text")

    def test_control_against_an_older_server_opens_with_no_kinds(
        self, release, tmp_path
    ):
        """A subscriber that asks for control frames, against every release
        before them: the release selects nothing, so the subscription opens
        with `control_kinds` empty and reads the rows it always did, with no
        control item among them."""
        _version, python = release
        process = subprocess.Popen(
            [python, "-I", str(PEER), "server", str(tmp_path / "data")],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert process.stdout is not None
            uri = process.stdout.readline().strip()

            async def attempt() -> tuple[str | None, frozenset[str], list]:
                async with streamcast.connect(
                    uri, offset=streamcast.EARLIEST, control={"replay_end"}
                ) as sub:
                    got = [
                        await asyncio.wait_for(sub.recv(), 10) for _ in range(SEALED)
                    ]
                    return sub.connection.subprotocol, sub.control_kinds, got

            selected, kinds, got = asyncio.run(attempt())
        finally:
            process.communicate(timeout=60)

        assert process.returncode == 0
        assert selected is None
        assert kinds == frozenset()
        assert [item[0] for item in got] == list(range(1, SEALED + 1))


class TestThisServer:
    def test_an_older_client_reads_it(self, release, tmp_path):
        version, python = release
        report = pair(sys.executable, python, tmp_path / "data")

        assert_works(report, client=version)
        assert report["greeting_version"] == _protocol.VERSION == 4
        # 0.19 reads the plain `metadata`, so this server still writes that
        # copy (#135); 0.20.1 reads the hint from `metadata_hint`.
        if version == "0.19.0":
            assert report["metadata"].endswith("/trades/trades.metadata.json")
        else:
            assert report["metadata"].endswith("/trades.metadata/version-hint.text")

    def test_it_takes_over_a_stream_an_older_server_wrote(self, release, tmp_path):
        """A box upgraded in place: the release serves and writes the stream,
        then this build serves the same directory to that release's client,
        which has not upgraded yet."""
        version, python = release
        root = tmp_path / "data"
        assert_works(pair(python, python, root), client=version)

        report = pair(sys.executable, python, root)

        assert_works(report, client=version, before=SEALED_ROWS + SENT_ROWS)


class TestTheMarks:
    def test_an_older_server_serves_a_log_with_marks_and_leaves_them(
        self, release, tmp_path
    ):
        """A box rolled back after this build deduped a publisher: the older
        server opens, seals, publishes and serves the log with the table of
        marks in its buffer, and leaves the table alone, so moving forward
        again resumes the dedupe where it was."""

        version, python = release
        root = tmp_path / "data"
        indices = (-100, -99)
        ours = [interop_peer.row(i) for i in indices]

        async def dedupe() -> None:
            stream = streamcast.StreamHandle.open(
                streamcast.Stream(
                    spec=streamcast.StreamSpec(
                        name="trades", schema=interop_peer.SCHEMA, exactly_once=True
                    ),
                    storage=streamcast.Storage(root=Path(root).absolute()),
                ),
                initialization="create_if_absent",
            )
            async with serve_streams([stream], "127.0.0.1", 0, maintain=False) as s:
                uri = f"ws://127.0.0.1:{s.sockets[0].getsockname()[1]}/trades"
                async with streamcast.publish(uri, publisher="a") as out:
                    assert await out.send_many(ours, seq=1) == [1, 2]

            await stream.aclose()

        async def reopened() -> tuple[int, int | None]:
            stream = streamcast.StreamHandle.open(
                streamcast.Stream(
                    spec=streamcast.StreamSpec(
                        name="trades", schema=interop_peer.SCHEMA, exactly_once=True
                    ),
                    storage=streamcast.Storage(root=Path(root).absolute()),
                ),
                initialization="create_if_absent",
            )
            try:
                writer = stream._writer  # noqa: SLF001
                assert writer is not None
                return await writer.probe("a")
            finally:
                await stream.aclose()

        asyncio.run(dedupe())
        report = pair(python, python, root)
        assert_works(
            report, client=version, before=[1_790_038_800_000_000 + i for i in indices]
        )
        assert asyncio.run(reopened()) == (2, 2)

    def test_a_release_refuses_exactly_once_on_an_unconfigured_stream(
        self, release, tmp_path
    ):
        """Real releases, not a fixture of their refusal: every one before
        0.23 refuses the unknown `publisher` parameter at the open, before
        anything is appended. Newer releases refuse this stream because it
        was not configured for deduplication. Neither falls back to at least
        once."""

        version, python = release
        process = subprocess.Popen(
            [python, "-I", str(PEER), "server", str(tmp_path / "data")],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert process.stdout is not None
            uri = process.stdout.readline().strip()

            async def attempt() -> None:
                await streamcast.publish(uri, publisher="a")

            with pytest.raises(streamcast.ExactlyOnceUnavailable) as refused:
                asyncio.run(attempt())

            supports_dedupe = tuple(map(int, version.split("."))) >= (0, 23, 0)
            assert refused.value.why == ("stream" if supports_dedupe else "broker")
        finally:
            process.communicate(timeout=60)

        assert process.returncode == 0
