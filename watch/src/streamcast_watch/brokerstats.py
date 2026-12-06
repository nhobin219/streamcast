"""Credential-free bounded GET; only status or failure kind leaves this reader."""

from __future__ import annotations

import asyncio
import http.client
import json
import math
import socket
import threading
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from streamcast_watch import names
from streamcast_watch.signals import AgeOfLastSuccess, FilesystemUse


@dataclass(frozen=True)
class StatsSettings:
    timeout: float = 10.0
    max_body: int = 8 * 1024 * 1024

    def __post_init__(self) -> None:
        if not math.isfinite(self.timeout) or self.timeout <= 0 or self.max_body <= 0:
            raise ValueError("stats timeout and max_body must be positive")


class StatsError(Exception):
    """A status or failure kind safe to log."""


def valid_url(value: object) -> bool:
    if not isinstance(value, str) or any(c.isspace() or ord(c) < 32 for c in value):
        return False

    try:
        url = urlsplit(value)
        return (
            url.scheme in {"http", "https"}
            and bool(url.hostname)
            and url.username is None
            and url.password is None
            and not url.query
            and not url.fragment
            and "?" not in value
            and "#" not in value
            and url.port != 0
        )
    except ValueError:
        return False


class BrokerStats:
    def __init__(self, settings: StatsSettings) -> None:
        self.settings = settings
        self._pending: dict[str, asyncio.Task[dict[str, Any]]] = {}

    async def read(self, url: str) -> dict[str, Any]:
        # DNS resolution cannot be interrupted by a socket timeout. Keep at most
        # one worker per URL, including after cancellation; later reads fail loudly
        # instead of filling the executor with queued requests.
        if url in self._pending and not self._pending[url].done():
            raise StatsError("previous stats request still running")

        pending = asyncio.create_task(asyncio.to_thread(self._get, url))
        self._pending[url] = pending

        def finished(task: asyncio.Task) -> None:
            _consume_failure(task)
            if self._pending.get(url) is task:
                del self._pending[url]

        pending.add_done_callback(finished)
        async with asyncio.timeout(self.settings.timeout):
            return await asyncio.shield(pending)

    def _get(self, url: str) -> dict[str, Any]:
        if not valid_url(url):
            raise StatsError("invalid stats URL")

        parsed = urlsplit(url)
        assert parsed.hostname is not None
        connection_type = (
            http.client.HTTPSConnection
            if parsed.scheme == "https"
            else http.client.HTTPConnection
        )
        connection = connection_type(
            parsed.hostname, parsed.port, timeout=self.settings.timeout
        )

        # shutdown, rather than close alone, interrupts a worker blocked in
        # getresponse() on drip-fed headers. The timer is bounded to this request.
        active_socket = None

        def abort() -> None:
            active = connection.sock or active_socket
            if active is not None:
                try:
                    active.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

        timer = threading.Timer(self.settings.timeout, abort)
        timer.daemon = True
        timer.start()
        failure = None
        body = bytearray()
        deadline = time.monotonic() + self.settings.timeout
        try:
            connection.request(
                "GET", parsed.path or "/", headers={"Accept": "application/json"}
            )
            active_socket = connection.sock
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError

            if active_socket is not None:
                active_socket.settimeout(remaining)

            response = connection.getresponse()
            if response.status != 200:
                raise StatsError(f"HTTP {response.status}")

            length = response.getheader("Content-Length")
            if length is not None and int(length) > self.settings.max_body:
                raise StatsError("stats body above bound")

            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError

                if connection.sock is not None:
                    connection.sock.settimeout(remaining)

                chunk = response.read1(
                    min(65536, self.settings.max_body + 1 - len(body))
                )
                body.extend(chunk)
                if len(body) > self.settings.max_body:
                    raise StatsError("stats body above bound")

                if not chunk:
                    break

        except (OSError, http.client.HTTPException, ValueError) as exc:
            failure = type(exc).__name__
        finally:
            timer.cancel()
            connection.close()

        if failure:
            raise StatsError(failure)

        try:
            decoded = json.loads(body)
        except (ValueError, RecursionError):
            raise StatsError("invalid stats JSON") from None

        if not isinstance(decoded, dict):
            raise StatsError("invalid stats shape")

        return decoded


def _consume_failure(task: asyncio.Task) -> None:
    if not task.cancelled():
        task.exception()


RETENTION = AgeOfLastSuccess(names.RETENTION_AGE, 10800)
FILESYSTEM = FilesystemUse(0.75)


def rows(data: dict[str, Any], target: str, at: float) -> list[dict[str, Any]]:
    """Validate whole before returning rows; error text is never copied."""
    result = []
    try:
        retention = data["retention"]
        filesystems = data["filesystems"]
        if not isinstance(retention, dict) or not isinstance(filesystems, dict):
            raise ValueError

        for stream, entry in retention.items():
            age = entry["age_s"]
            if (
                isinstance(age, bool)
                or not isinstance(age, int | float)
                or not math.isfinite(age)
                or age < 0
            ):
                raise ValueError

            result.extend(
                RETENTION.rows(
                    age,
                    at=at,
                    service=names.PUBLISHER,
                    attributes={names.TARGET: target, names.STREAM: stream},
                )
            )

        for profile, entry in filesystems.items():
            values = [
                entry[k] for k in ("used_bytes", "available_bytes", "capacity_bytes")
            ]
            if any(
                isinstance(v, bool) or not isinstance(v, int) or v < 0 or v > 2**63 - 1
                for v in values
            ):
                raise ValueError

            result.extend(
                FILESYSTEM.rows(
                    *values,
                    at=at,
                    service=names.PUBLISHER,
                    attributes={names.TARGET: target, names.STORAGE_PROFILE: profile},
                )
            )
    except (KeyError, TypeError, ValueError, OverflowError):
        raise StatsError("missing or invalid retention/filesystems") from None

    return result
