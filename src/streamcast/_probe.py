"""Small process probes: no storage opens, writes, or credential diagnostics."""

from __future__ import annotations

import argparse
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import urlopen

from streamcast_supervise._role import add_role_arguments, role_ready


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="streamcast probe")
    commands = parser.add_subparsers(dest="kind", required=True)
    for kind in ("live", "ready"):
        command = commands.add_parser(kind)
        command.add_argument("--url", required=True)

    add_role_arguments(commands.add_parser("role"))
    args = parser.parse_args(argv)
    if args.kind == "role":
        return 0 if role_ready(args.run_dir, args.role, args.group) else 1

    route = "/livez" if args.kind == "live" else "/readyz"
    try:
        target = urlsplit(args.url)
        if (
            target.scheme not in ("http", "https")
            or target.username is not None
            or target.query
            or target.fragment
        ):
            return 1

        with urlopen(args.url.rstrip("/") + route, timeout=2.0) as response:
            return 0 if response.status == 200 else 1

    except (OSError, URLError, ValueError, TypeError):
        return 1
