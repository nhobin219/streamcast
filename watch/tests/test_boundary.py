"""The AWS seam is one module: nothing else in the watch imports boto3."""

from __future__ import annotations

import ast
import inspect
import subprocess
import sys
from pathlib import Path

from streamcast_watch import liveness

SOURCE = Path(__file__).parents[1] / "src" / "streamcast_watch"
AWS = ("boto3", "botocore", "aiobotocore", "s3transfer")


def importers(path: Path) -> set[str]:
    found = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            modules = [node.module or ""]
        elif isinstance(node, ast.Call) and node.args:
            arg = node.args[0]
            modules = (
                [arg.value]
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str)
                else []
            )
        else:
            continue

        found.update(m for m in modules if m.split(".")[0] in AWS)

    return found


def test_only_aws_imports_boto3():
    """Every module but `aws.py`, read as source: no import of boto3 or
    botocore, and no `import_module`/`__import__` of one by name. Falsified
    by importing botocore's exceptions in `alerter.py`."""
    by_module = {path.name: importers(path) for path in sorted(SOURCE.rglob("*.py"))}
    assert by_module.pop("aws.py") >= {"boto3", "botocore.exceptions"}
    assert {name: found for name, found in by_module.items() if found} == {}


def test_the_rest_imports_without_boto3():
    """In a fresh interpreter where boto3 cannot be imported, the CLI and
    every other module still import, and `aws` refuses to build a seam
    with what to install."""
    script = """
import sys
class Refuse:
    def find_spec(self, name, path=None, target=None):
        if name.split('.')[0] in ('boto3', 'botocore'):
            raise ImportError(name)
sys.meta_path.insert(0, Refuse())
import streamcast_watch, streamcast_watch.cli, streamcast_watch.aws as aws
try:
    aws.SnsNotifier.new('arn:aws:sns:us-west-1:123456789012:a')
except aws.AwsUnavailable as exc:
    print(exc)
"""
    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=True
    )
    assert (
        done.stdout.strip() == "the AWS seam needs boto3: install streamcast-watch[aws]"
    )


def test_the_beat_reads_no_finding():
    """Adding findings or importing Verdict must violate this boundary."""
    assert list(inspect.signature(liveness.due).parameters) == [
        "now",
        "evaluated",
        "oldest_pending",
        "last_beat",
        "beat_every",
        "overdue",
    ]
    tree = ast.parse((SOURCE / "liveness.py").read_text())
    modules = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            modules.append(node.module or "")
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)

    assert not any(module.split(".")[-1] in {"rules", "window"} for module in modules)
