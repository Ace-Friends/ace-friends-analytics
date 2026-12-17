"""Keep domain rules and use cases runnable without the web or storage adapters."""

import ast
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    "layer,allowed",
    [
        ("domain", {"domain"}),
        ("application", {"application", "domain"}),
        ("api", {"api", "application", "domain", "core"}),
    ],
)
def test_dependencies_point_inward(layer, allowed):
    root = Path(__file__).resolve().parents[1] / "server" / layer
    for path in root.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [node.module or ""]
                if node.module == "server":
                    modules = [f"server.{alias.name}" for alias in node.names]
            else:
                continue
            for module in modules:
                package, _, submodule = module.partition(".")
                if package == "server":
                    assert submodule.split(".")[0] in allowed, (path, module)
                if layer != "api":
                    assert package not in {"fastapi", "starlette", "uvicorn"}, (path, module)
                assert package not in {"aiokafka", "clickhouse_connect"}, (path, module)
