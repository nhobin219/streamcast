"""The client distribution cannot reach the broker, even through hidden imports."""

from __future__ import annotations

import ast
import importlib.metadata
import inspect
import json
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import streamcast_client
from packaging.requirements import Requirement

import streamcast

ROOT = Path(__file__).parents[1]
SOURCE = ROOT / "client" / "src" / "streamcast_client"
HEAVY = {
    "streamcast",
    "streamcast_supervise",
    "litelink",
    "pyarrow",
    "duckdb",
    "pyiceberg",
    "fastapi",
    "starlette",
    "uvicorn",
    "pydantic",
    "psycopg",
}


def test_client_source_imports_nothing_heavy():
    violations = []
    for path in sorted(SOURCE.rglob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]

            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""]

            elif isinstance(node, ast.Call):
                func = node.func
                if (
                    isinstance(func, ast.Attribute) and func.attr == "import_module"
                ) or (
                    isinstance(func, ast.Name)
                    and func.id in {"import_module", "__import__"}
                ):
                    # No dynamic loading escape hatch, including nonliteral names.
                    violations.append(f"{path}:{node.lineno}: dynamic import")

            for name in names:
                if name.split(".")[0] in HEAVY:
                    violations.append(f"{path}:{getattr(node, 'lineno', 0)}: {name}")

        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name == "__getattr__":
                    violations.append(f"{path}:{node.lineno}: module __getattr__")

    assert not violations, "\n".join(violations)


def test_fresh_interpreter_loads_nothing_heavy():
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "import sys, streamcast_client; print(__import__('json').dumps(sorted(sys.modules)))",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    loaded = json.loads(result.stdout)
    assert not [name for name in loaded if name.split(".")[0] in HEAVY]


def test_client_requires_only_the_light_set():
    requirements = [
        Requirement(value)
        for value in importlib.metadata.requires("streamcast-client") or []
    ]
    assert {req.name for req in requirements} == {
        "websockets",
        "msgspec",
        "opentelemetry-api",
    }
    assert all(req.marker is None for req in requirements)
    assert (
        importlib.metadata.metadata("streamcast-client")["Requires-Python"]
        == importlib.metadata.metadata("streamcast")["Requires-Python"]
    )


def test_streamcast_reexports_the_same_objects():
    for name in streamcast_client.__all__:
        if name != "connect":
            assert getattr(streamcast, name) is getattr(streamcast_client, name), name


def test_full_connect_accepts_the_light_keywords(tmp_path):
    full = inspect.signature(streamcast.connect).parameters
    light = inspect.signature(streamcast_client.connect).parameters
    for name, parameter in light.items():
        assert full[name].kind == parameter.kind
        assert full[name].default == parameter.default

    # Construction, cursor resolution, URL validation and websocket options all
    # pass through the shared connector; catch-up has its own tests.
    path = tmp_path / "cursor"
    path.write_text("7\n")
    kwargs: dict[str, Any] = {
        "offset": 5,
        "cursor": path,
        "where": {"side": 1},
        "compression": "deflate",
        "additional_headers": {"Authorization": "test"},
        "open_timeout": 2,
    }
    uri = "ws://localhost/trades"
    a = streamcast.connect(uri, **kwargs)
    b = streamcast_client.connect(uri, **kwargs)
    assert a._resolve() == b._resolve() == 5
    assert a._where == b._where == {"side": 1}
    assert (
        a._kwargs
        == b._kwargs
        == {
            "compression": "deflate",
            "additional_headers": {"Authorization": "test"},
            "open_timeout": 2,
        }
    )
    assert a._recovery is b._recovery is None
    assert a._remote is b._remote is None
    assert (
        streamcast.connect(uri, cursor=path)._resolve()
        == streamcast_client.connect(uri, cursor=path)._resolve()
        == 8
    )
    for factory in (streamcast.connect, streamcast_client.connect):
        try:
            factory(uri + "?offset=1", offset=2)
        except ValueError:
            pass
        else:
            raise AssertionError("both factories must refuse duplicate offsets")


def test_versions_agree():
    root = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    client = tomllib.loads((ROOT / "client" / "pyproject.toml").read_text())["project"]
    assert (
        root["version"]
        == client["version"]
        == streamcast.__version__
        == streamcast_client.__version__
    )
    pin = next(
        Requirement(value)
        for value in root["dependencies"]
        if Requirement(value).name == "streamcast-client"
    )
    assert str(pin.specifier) == f"=={root['version']}"
