"""Where a run of `load.py` was made, kept with its result.

Figures compare only within one session on one machine, so each `result.json`
says which session and machine, and what was run there.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

INSTALLED = """
import importlib.metadata, json, sys, streamcast
print(json.dumps({
    "source": streamcast.__file__,
    "python": sys.version.split()[0],
    **{name: importlib.metadata.version(name) for name in ("streamcast", "litelink")},
}))
"""


def session_tag() -> str:
    return f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{os.urandom(3).hex()}"


def installed(python: Path, env: dict[str, str]) -> dict[str, str]:
    """What the broker and the roles run: the versions `python` imports, and
    the commit they are at when that is a checkout."""
    # Isolated from the directory this runs in, which may be another checkout.
    found = subprocess.run(
        [python, "-P", "-c", INSTALLED],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    versions = json.loads(found.stdout)
    return versions | {"commit": commit(Path(versions["source"]).parent)}


def commit(directory: Path) -> str:
    """The commit checked out there, marked when the files differ from it."""

    def git(*args: str) -> str | None:
        ran = subprocess.run(
            ["git", "-C", directory, *args], capture_output=True, text=True
        )
        return ran.stdout.strip() if ran.returncode == 0 else None

    head = git("rev-parse", "HEAD")
    if head is None:
        return "not a checkout"

    return head + (" (modified)" if git("status", "--porcelain") else "")


def rustfs_identity(binary: str) -> dict[str, str]:
    shown = subprocess.run([binary, "--version"], capture_output=True, text=True)
    with open(binary, "rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()

    return {"version": shown.stdout.partition("\n")[0], "sha256": digest}


def machine() -> dict[str, str | int]:
    """`boot_id` is the machine and its uptime at once: two results that share
    it ran on one host, between two of its boots."""
    cpu = {
        key.strip(): value.strip()
        for key, _, value in (
            line.partition(":")
            for line in Path("/proc/cpuinfo").read_text().splitlines()
        )
    }
    memory = Path("/proc/meminfo").read_text().split()[1]
    return {
        "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "kernel": f"{platform.system()} {platform.release()} {platform.machine()}",
        # x86 names its model; Arm gives the part's number.
        "cpu": cpu.get("model name") or cpu.get("CPU part", "unknown"),
        "cpus": os.cpu_count() or 0,
        "memory_mib": int(memory) // 1024,
    }


def provenance(
    *,
    session: str,
    python: Path,
    env: dict[str, str],
    rustfs: str,
    broker: set[int],
    load: set[int],
) -> dict:
    return {
        "session": session,
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "command": sys.argv,
        "benchmark_commit": commit(Path(__file__).parent),
        "installed": installed(python, env),
        "machine": machine(),
        "broker_cpus": sorted(broker),
        "load_cpus": sorted(load),
        "rustfs": rustfs_identity(rustfs),
    }
