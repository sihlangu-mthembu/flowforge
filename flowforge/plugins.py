"""Drop-in plugin loader for custom FlowForge nodes.

Place any `.py` file in `plugins/` exporting:
  - NODE_SPEC: dict matching the FlowForge node catalog schema
  - async def execute(node, items, ctx) -> dict[str, list[dict]]

Plugins are automatically discovered and registered without editing core files.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Any, Callable

PLUGINS_DIR = Path(__file__).resolve().parent.parent / "plugins"


def load_plugins(plugins_dir: Path = PLUGINS_DIR) -> tuple[list[dict[str, Any]], dict[str, Callable]]:
    specs: list[dict[str, Any]] = []
    handlers: dict[str, Callable] = {}
    if not plugins_dir.is_dir():
        return specs, handlers

    for path in sorted(plugins_dir.glob("*.py")):
        if path.name.startswith("_"):
            continue
        mod_name = f"flowforge_plugin_{path.stem}"
        try:
            spec = importlib.util.spec_from_file_location(mod_name, path)
            if not spec or not spec.loader:
                continue
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            node_spec = getattr(mod, "NODE_SPEC", None)
            execute_fn = getattr(mod, "execute", None)
            if isinstance(node_spec, dict) and callable(execute_fn) and node_spec.get("type"):
                tagged = {**node_spec, "plugin": path.name}
                specs.append(tagged)
                handlers[str(node_spec["type"])] = execute_fn
        except Exception as exc:
            print(f"[flowforge] warning: failed to load plugin {path.name}: {exc}")
    return specs, handlers
