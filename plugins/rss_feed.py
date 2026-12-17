"""Example FlowForge plugin: RSS / Atom Feed Reader."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from typing import Any

import httpx

from flowforge.expressions import resolve_value

NODE_SPEC: dict[str, Any] = {
    "type": "plugin_rss_feed",
    "label": "RSS / Atom Feed",
    "category": "Plugins",
    "color": "#fb923c",
    "icon": "📰",
    "inputs": ["main"],
    "outputs": ["main", "error"],
    "description": "Plugin: fetch and parse any live RSS or Atom XML feed into structured article items.",
    "fields": [
        {"name": "url", "label": "Feed URL", "kind": "text", "default": "https://hnrss.org/frontpage?count=5"},
        {"name": "limit", "label": "Max items", "kind": "number", "default": 5},
    ],
}


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


async def execute(node: dict[str, Any], items: list[dict[str, Any]], ctx: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    cfg = node.get("config") or {}
    limit = max(1, min(int(cfg.get("limit") or 5), 50))
    out: list[dict[str, Any]] = []
    async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
        for item in items:
            url = str(resolve_value(cfg.get("url", ""), item, ctx["node_outputs"], ctx["secrets"])).strip()
            if not url:
                raise ValueError("RSS Feed plugin requires a feed URL")
            resp = await client.get(url)
            resp.raise_for_status()
            root = ET.fromstring(resp.text)
            entries = [el for el in root.iter() if _strip_ns(el.tag) in ("item", "entry")][:limit]
            for el in entries:
                rec: dict[str, Any] = {}
                for child in el:
                    k = _strip_ns(child.tag)
                    if k in ("title", "link", "pubDate", "published", "updated", "description", "summary"):
                        val = (child.text or "").strip()
                        if not val and k == "link":
                            val = child.attrib.get("href", "")
                        rec[k] = val[:400]
                if rec:
                    out.append(rec)
    return {"main": out}
