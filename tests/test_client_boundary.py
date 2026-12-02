"""The publish/subscribe module closure is ready to move into a light package.

The package initializer still loads the broker until the distribution split;
this follows explicit imports, including annotations and function bodies.
"""

from __future__ import annotations

import ast
from pathlib import Path

SOURCE = Path(__file__).parents[1] / "src" / "streamcast"
HEAVY = {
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


def test_the_client_modules_reach_no_heavy_module():
    pending = ["streamcast._publish", "streamcast._client"]
    visited = set()
    violations = []
    while pending:
        module = pending.pop()
        if module in visited:
            continue

        visited.add(module)
        path = SOURCE.parent / (module.replace(".", "/") + ".py")
        assert path.is_file(), module
        for node in ast.walk(ast.parse(path.read_text())):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]

            elif isinstance(node, ast.ImportFrom):
                assert node.level == 0, f"resolve relative import: {path}:{node.lineno}"
                if node.module == "streamcast":
                    names = [f"streamcast.{alias.name}" for alias in node.names]

                else:
                    names = [node.module or ""]

            elif isinstance(node, ast.Call):
                func = node.func
                if (
                    isinstance(func, ast.Attribute) and func.attr == "import_module"
                ) or (
                    isinstance(func, ast.Name)
                    and func.id in {"import_module", "__import__"}
                ):
                    violations.append(f"{module}:{node.lineno}: dynamic import")

            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name == "__getattr__":
                    violations.append(f"{module}:{node.lineno}: __getattr__")

            for name in names:
                if name.split(".")[0] in HEAVY:
                    violations.append(f"{module}:{getattr(node, 'lineno', 0)}: {name}")

                elif name.startswith("streamcast."):
                    pending.append(name)

    assert not violations, "\n".join(violations)
