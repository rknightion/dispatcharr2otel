"""Catch manifest v2 sandbox bypass patterns not covered by Ruff TID251."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_PLUGIN = Path(__file__).resolve().parents[1] / "dispatcharr2otel"
_PATH_IO = {"read_text", "write_text", "read_bytes", "write_bytes"}
_MAPPING_MUTATORS = {
    "clear",
    "pop",
    "popitem",
    "setdefault",
    "update",
    "__setitem__",
    "__delitem__",
    "__ior__",
}


def _violations(source: str, module: str) -> list[tuple[int, str]]:
    tree = ast.parse(source)
    aliases: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            aliases.update((item.asname or item.name, item.name) for item in node.names)
        if isinstance(node, ast.ImportFrom) and node.module == "sys":
            aliases.update((item.asname or item.name, f"sys.{item.name}") for item in node.names)

    def name(node: ast.AST) -> str:
        if isinstance(node, ast.Name):
            return aliases.get(node.id, node.id)
        if isinstance(node, ast.Attribute):
            return f"{name(node.value)}.{node.attr}"
        if isinstance(node, ast.Subscript):
            if isinstance(node.slice, ast.Constant) and node.slice.value == "__builtins__":
                return "__builtins__"
            return name(node.value)
        return ""

    def protected(node: ast.AST) -> bool:
        qualified = name(node)
        return (
            "__builtins__" in qualified.split(".")
            or qualified == "sys.modules"
            or (qualified.startswith("sys.modules."))
        )

    errors: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        # Built-in open() is the only file opener. Keep the one guarded HTTP
        # opener distinct without trying to infer Path types through expressions.
        if isinstance(node, ast.Attribute) and (
            node.attr in _PATH_IO
            or (
                node.attr == "open"
                and not (module == "otlp.py" and name(node.value) == "self._opener")
            )
        ):
            errors.append((node.lineno, "Use built-in open() for filesystem I/O"))
        if (
            isinstance(node, (ast.Attribute, ast.Name, ast.Subscript))
            and isinstance(node.ctx, (ast.Store, ast.Del))
            and protected(node)
        ):
            errors.append((node.lineno, "Do not mutate sys.modules or __builtins__"))
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in _MAPPING_MUTATORS
            and protected(node.func.value)
        ):
            errors.append((node.lineno, "Do not mutate sys.modules or __builtins__"))
    return errors


def test_shipped_plugin_does_not_bypass_manifest_v2_sandbox() -> None:
    violations = [
        f"{path.relative_to(_PLUGIN)}:{line}: {message}"
        for path in sorted(_PLUGIN.rglob("*.py"))
        for line, message in _violations(
            path.read_text(encoding="utf-8"), path.relative_to(_PLUGIN).as_posix()
        )
    ]
    assert not violations, "\n".join(violations)


@pytest.mark.parametrize(
    "source",
    [
        'from pathlib import Path as P; P("example").open("rb")',
        "path.read_text()",
        'path.write_text("example")',
        "path.read_bytes()",
        'path.write_bytes(b"example")',
        'import sys as s; s.modules["example"] = None',
        'from sys import modules as loaded; del loaded["example"]',
        'import sys; sys.modules.pop("example", None)',
        "__builtins__ = {}",
        'del globals()["__builtins__"]["open"]',
        'owner.__builtins__["open"] = replacement',
    ],
)
def test_hygiene_guard_flags_forbidden_source(source: str) -> None:
    assert _violations(source, "example.py")


def test_hygiene_guard_permits_builtin_open_and_read_only_module_lookup() -> None:
    assert not _violations('import sys; sys.modules.get("example"); open("example")', "example.py")
