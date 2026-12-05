"""The watch distribution's metadata, as the approved design binds it."""

from __future__ import annotations

import tomllib
from pathlib import Path

ROOT = Path(__file__).parents[2]


def test_aws_extra_is_declared_and_locked():
    """`aws = ["boto3>=1.34.41"]`: the floor whose default credential chain
    reads EKS Pod Identity. Declared in the project and carried by the lock,
    so `uv lock --check` agrees with the metadata a wheel is built from.
    Falsified by removing the extra from `watch/pyproject.toml`: the
    project had no optional dependencies."""
    project = tomllib.loads((ROOT / "watch/pyproject.toml").read_text())["project"]
    assert project["optional-dependencies"] == {"aws": ["boto3>=1.34.41"]}
    assert not any(dep.startswith("boto3") for dep in project["dependencies"])

    lock = tomllib.loads((ROOT / "uv.lock").read_text())
    watch = next(p for p in lock["package"] if p["name"] == "streamcast-watch")
    assert watch["metadata"]["provides-extras"] == ["aws"]
    assert {
        "name": "boto3",
        "marker": "extra == 'aws'",
        "specifier": ">=1.34.41",
    } in watch["metadata"]["requires-dist"]
