"""Check a maintenance role's plan and heartbeat using only the standard library."""

from __future__ import annotations

import argparse
import json
import math
import time
from pathlib import Path

from streamcast_supervise._names import NAME, Role

ROLE_NAMES = tuple(role.value for role in Role)


def role_ready(run_dir: Path, role: str, group: str) -> bool:
    if role not in ROLE_NAMES or NAME.fullmatch(group) is None:
        return False

    try:
        plan = json.loads((run_dir / "plan.json").read_text())
        status = json.loads((run_dir / "status" / f"{role}.{group}.json").read_text())
        every = float(plan["roles"][f"{role}.{group}"]["every"])
        age = time.time() - float(status["heartbeat_at"])
        return (
            plan["format"] == 1
            and plan["state"] == "serving"
            and status["boot_id"] == plan["boot_id"]
            and status["applied_generation"] == plan["generation"]
            and math.isfinite(every)
            and every > 0
            and 0 <= age < max(30.0, 3 * every)
        )
    except (OSError, ValueError, TypeError, KeyError):
        return False


def add_role_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--role", choices=ROLE_NAMES, required=True)
    parser.add_argument("--group", required=True)


def main() -> int:
    parser = argparse.ArgumentParser(prog="streamcast probe role")
    add_role_arguments(parser)
    args = parser.parse_args()
    return 0 if role_ready(args.run_dir, args.role, args.group) else 1


if __name__ == "__main__":
    raise SystemExit(main())
