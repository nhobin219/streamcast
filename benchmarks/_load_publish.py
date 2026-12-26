"""sortie's publishers, many to one process: the traffic of `load.py`.

    python benchmarks/_load_publish.py '<json>'      # started by load.py

Each simulated sortie copies sortie's `live/_publisher.py` (at eaf2ac68):
one connection to the stream, one row a frame, up to 64 in flight, a row
leaving the outbox only on its ack, a 16 MiB outbox that drops what does not
fit, and a reconnect with a 1 s to 30 s backoff that re-sends from the first
row not acknowledged.

**Open loop.** Rows are offered at the times a seeded schedule gives,
whatever the broker does, and latency runs from that time to the ack. Timing
from the send instead would hide the wait of every row queued behind a slow
one, which is the wait a saturated broker causes.
"""

from __future__ import annotations

import asyncio
import json
import math
import random
import resource
import sys
import time
from array import array
from collections import Counter, deque
from collections.abc import Iterator
from contextlib import suppress
from dataclasses import dataclass, field, replace
from pathlib import Path

import msgspec
from streamcast_client import Rejected, publish
from streamcast_watch import otel

OUTBOX_BYTES = 16 << 20  # sortie's `Settings.streamcast_outbox_bytes`
MAX_IN_FLIGHT = 64
BACKOFF_S = (1.0, 30.0)
LONGEST_BODY = 865_720
"""The longest line in the live stream: the tail of the body sizes ends here,
which also keeps every row under the broker's 1 MiB frame."""

_TEXT = {"type": ["string", "null"]}
_TEXTS = {"type": ["array", "null"], "items": {"type": "string"}}
SCHEMA = {
    # sortie's `live/_rows.py` LOGS_SCHEMA at eaf2ac68: the columns of
    # `examples/otel/logs.py`, then sortie's own.
    "type": "object",
    "properties": {
        "time_unix_nano": {"type": "integer"},
        "observed_time_unix_nano": {"type": "integer"},
        "severity_number": {"type": ["integer", "null"], "format": "int32"},
        "severity_text": _TEXT,
        "service": _TEXT,
        "body": {**otel.ANY_VALUE, "type": ["object", "null"]},
        "trace_id": otel.TRACE_ID,
        "span_id": otel.SPAN_ID,
        "trace_flags": {"type": ["integer", "null"], "format": "int32"},
        "event_name": _TEXT,
        "scope": otel.SCOPE,
        "attributes": otel.ATTRIBUTES,
        "resource": otel.ATTRIBUTES,
        "source": {"type": "string"},
        "line_number": {"type": ["integer", "null"]},
        "session_id": _TEXT,
        "root_session_id": _TEXT,
        "ancestors": _TEXTS,
        "launch_id": _TEXT,
        "root_launch_id": _TEXT,
        "launch_ancestors": _TEXTS,
        "agent": _TEXT,
        "job": _TEXT,
        "harness": _TEXT,
        "harness_version": _TEXT,
    },
    "required": ["time_unix_nano", "observed_time_unix_nano", "source"],
}


@dataclass(frozen=True)
class Traffic:
    """The load, per publisher. README.md says where each default is from."""

    publishers: int
    rate: float
    burst: int
    body_median: float
    body_mean: float
    seed: int


@dataclass(frozen=True)
class Work:
    """One worker process's share of the publishers, and when to run them.

    `start` and `stop` are on the monotonic clock, which every process on the
    machine shares."""

    uri: str
    traffic: Traffic
    first: int
    step: int
    start: float
    stop: float
    drain_s: float
    output: str


@dataclass
class Counts:
    """What became of every row offered. Each is in exactly one of
    `acknowledged_in_window`, `acknowledged_late`, `rejected`, `dropped`,
    `attempted` and `never_sent`, so the six add up to `offered`."""

    offered: int = 0
    offered_bytes: int = 0
    acknowledged_in_window: int = 0
    """Before the load stopped."""
    acknowledged_late: int = 0
    """While the publishers drained."""
    rejected: int = 0
    """Refused by the broker, which a sortie does not send again."""
    dropped: int = 0
    """Did not fit the outbox."""
    attempted: int = 0
    """A send was begun, and no answer had come by the end of the drain.
    Whether the broker has them is not known here, nor whether they were ever
    written: a send raises the same way when the connection closed before its
    frame as when it closed after."""
    never_sent: int = 0
    """No send was ever begun, where a real sortie would go on sending. The
    broker has never seen them."""
    held_peak: int = 0
    """The most rows one publisher held at once, in flight or waiting."""
    windows_filled: int = 0
    """Times a publisher had 64 rows in flight and more behind them."""
    late_s: float = 0.0
    """How late this process itself ever was in offering a burst."""
    cpu_s: float = 0.0
    errors: Counter[str] = field(default_factory=Counter)


@dataclass(slots=True)
class Held:
    due: float
    size: int
    row: dict[str, object]
    attempted: bool = False
    """Set before the send and never cleared, so that a row without it is
    certain not to have reached the broker."""
    settled: bool = False
    """Acknowledged or rejected, and counted: one sent again after a
    reconnect can be answered twice."""


def text_pool(seed: int, size: int = 4 << 20) -> str:
    """Synthetic transcript text that every body is a slice of.

    Words of one vocabulary, common ones often, because compression is part
    of the roles' work: repeated filler would shrink to nothing and random
    bytes would not shrink at all. This shrinks to about 900 bytes a row in
    Parquet, where the office's early copies hold about 940. A Parquet page
    holds about 1 MiB, so two slices of a pool this size seldom overlap inside
    one.
    """
    rng = random.Random(seed)
    letters = "etaoinshrdlucmfwypvbgkjqxz0123456789_/.-"
    words = ["".join(rng.choices(letters, k=rng.randint(2, 11))) for _ in range(3_000)]
    weights = [1 / (rank + 2) ** 1.2 for rank in range(len(words))]
    pool: list[str] = []
    for index, word in enumerate(rng.choices(words, weights, k=size // 7)):
        # Transcript lines are JSON, so their quotes are escaped on the wire.
        pool.append(f'"{word}":' if index % 12 == 0 else word)

    return " ".join(pool)


class Lines:
    """One sortie's transcript lines, as `_rows.line_row` builds them."""

    def __init__(self, index: int, traffic: Traffic, pool: str) -> None:
        self._rng = random.Random(f"{traffic.seed}/lines/{index}")
        self._pool = pool
        # A lognormal has the median and mean it is given. Its 99th percentile
        # for the live stream's two is 28 KB, where the live one is 39 KB.
        self._mu = math.log(traffic.body_median)
        self._sigma = math.sqrt(2 * math.log(traffic.body_mean / traffic.body_median))
        identity = self._rng.randbytes(16).hex()
        self._number = 0
        self._fixed = {
            "severity_number": None,
            "severity_text": None,
            "service": "sortie",
            "trace_id": identity,
            "span_id": identity[:16],
            "trace_flags": 1,
            "event_name": None,
            "scope": {"name": "sortie", "version": "0.42.0"},
            "attributes": None,
            "resource": None,
            "source": "transcript",
            "session_id": f"{identity[:8]}-{identity[8:12]}-{identity[12:]}",
            "root_session_id": f"{identity[:8]}-{identity[8:12]}-{identity[12:]}",
            "ancestors": [],
            "launch_id": identity,
            "root_launch_id": identity,
            "launch_ancestors": [],
            "agent": "developer",
            "job": f"sortie-developer-{identity[:8]}",
            "harness": "claude",
            "harness_version": None,
        }

    def next(self) -> dict[str, object]:
        size = self._rng.lognormvariate(self._mu, self._sigma)
        size = min(LONGEST_BODY, max(1, round(size)))
        at = self._rng.randrange(len(self._pool))
        text = self._pool[at : at + size]
        while len(text) < size:
            text += self._pool[: size - len(text)]

        self._number += 1
        now = time.time_ns()
        return {
            "time_unix_nano": now,
            "observed_time_unix_nano": now,
            "line_number": self._number,
            "body": {"string_value": text},
            **self._fixed,
        }


def bursts(index: int, traffic: Traffic, start: float, stop: float) -> Iterator[float]:
    """When one publisher's bursts are due: a Poisson process, so publishers
    are independent and bursts from several of them sometimes coincide."""
    rng = random.Random(f"{traffic.seed}/bursts/{index}")
    due = start
    while True:
        due += rng.expovariate(traffic.rate / traffic.burst)
        if due >= stop:
            return

        yield due


class Publisher:
    """One sortie's outbox, and the connection that empties it."""

    def __init__(
        self,
        uri: str,
        lines: Lines,
        due: Iterator[float],
        burst: int,
        stop: float,
        counts: Counts,
        latencies: array[float],
    ) -> None:
        self._uri = uri
        self._lines = lines
        self._due = due
        self._burst = burst
        self._stop = stop
        self._counts = counts
        self._latencies = latencies
        self._box: deque[Held] = deque()
        self._bytes = 0
        self._wake = asyncio.Event()
        self._finished = False

    async def offer(self) -> None:
        counts = self._counts
        for due in self._due:
            await asyncio.sleep(due - time.monotonic())
            counts.late_s = max(counts.late_s, time.monotonic() - due)
            for _ in range(self._burst):
                row = self._lines.next()
                size = len(msgspec.json.encode(row))
                counts.offered += 1
                counts.offered_bytes += size
                if self._bytes + size > OUTBOX_BYTES:
                    counts.dropped += 1
                    continue

                self._box.append(Held(due, size, row))
                self._bytes += size

            counts.held_peak = max(counts.held_peak, len(self._box))
            self._wake.set()

        self._finished = True
        self._wake.set()

    async def send(self) -> None:
        """Connect and pump until every offered row is settled."""
        delay = BACKOFF_S[0]
        while not (self._finished and not self._box):
            try:
                # The broker is on loopback: a proxy in the environment is not
                # between the two.
                async with publish(
                    self._uri, max_in_flight=MAX_IN_FLIGHT, proxy=None
                ) as sender:
                    delay = BACKOFF_S[0]
                    await self._pump(sender)

                return
            except Exception as exc:  # noqa: BLE001 — sortie retries every one
                received = getattr(exc, "rcvd", None)
                code = "" if received is None else f" {received.code}"
                self._counts.errors[f"{type(exc).__name__}{code}"] += 1

            await asyncio.sleep(delay)
            delay = min(delay * 2, BACKOFF_S[1])

    async def _pump(self, sender) -> None:  # noqa: ANN001 — a Publication
        # Row i in flight is the outbox's row i: acks come in order.
        in_flight: deque[asyncio.Future[int | None]] = deque()
        while True:
            while len(in_flight) < min(MAX_IN_FLIGHT, len(self._box)):
                held = self._box[len(in_flight)]
                held.attempted = True
                sent = await sender.submit(held.row)
                sent.add_done_callback(lambda done, held=held: self._ack(done, held))
                in_flight.append(sent)

            if not in_flight:
                if self._finished:
                    return

                self._wake.clear()
                await self._wake.wait()
                continue

            self._counts.windows_filled += len(self._box) > len(in_flight)
            with suppress(Rejected):
                await in_flight[0]

            in_flight.popleft()
            self._bytes -= self._box.popleft().size

    def _ack(self, done: asyncio.Future[int | None], held: Held) -> None:
        if done.cancelled() or held.settled:
            return

        error = done.exception()
        if error is None:
            now = time.monotonic()
            held.settled = True
            if now < self._stop:
                self._counts.acknowledged_in_window += 1
            else:
                self._counts.acknowledged_late += 1

            self._latencies.append(held.due)
            self._latencies.append(now - held.due)
        elif isinstance(error, Rejected):
            held.settled = True
            self._counts.rejected += 1

    def unsettled(self) -> Counter[str]:
        """What is left in the outbox, by whether a send of it ever began."""
        return Counter(
            "attempted" if held.attempted else "never_sent"
            for held in self._box
            if not held.settled
        )


async def run(work: Work) -> tuple[Counts, array[float]]:
    counts, latencies = Counts(), array("d")
    traffic = work.traffic
    pool = text_pool(traffic.seed)
    publishers = [
        Publisher(
            work.uri,
            Lines(index, traffic, pool),
            bursts(index, traffic, work.start, work.stop),
            traffic.burst,
            work.stop,
            counts,
            latencies,
        )
        for index in range(work.first, traffic.publishers, work.step)
    ]
    # Connected before the schedule starts, so the first bursts measure the
    # broker rather than a hundred handshakes at once.
    senders = [asyncio.create_task(publisher.send()) for publisher in publishers]
    await asyncio.sleep(work.start - time.monotonic())
    cpu = time.process_time()
    offers = [asyncio.create_task(publisher.offer()) for publisher in publishers]
    await asyncio.sleep(work.stop - time.monotonic())
    counts.cpu_s = time.process_time() - cpu
    await asyncio.gather(*offers)
    late = set(senders)
    if senders:  # none in an idle run
        drain = work.stop + work.drain_s - time.monotonic()
        _, late = await asyncio.wait(senders, timeout=drain)

    # Copied before the senders are cancelled: closing one can still take acks,
    # for rows this has just counted as unanswered.
    left = sum((publisher.unsettled() for publisher in publishers), Counter())
    ended = replace(counts, errors=Counter(counts.errors), **left), latencies[:]
    for task in late:
        task.cancel()

    await asyncio.gather(*senders, return_exceptions=True)
    return ended


def main() -> None:
    work = msgspec.json.decode(sys.argv[1], type=Work)
    # A sortie holds two connections at most; this process holds many.
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    counts, latencies = asyncio.run(run(work))
    output = Path(work.output)
    with output.with_suffix(".latencies").open("wb") as file:
        latencies.tofile(file)

    output.write_text(json.dumps(msgspec.to_builtins(counts)))


if __name__ == "__main__":
    main()
