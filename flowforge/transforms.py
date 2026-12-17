"""B2: Core n8n-class Data Transformation Nodes (15 built-in nodes)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import io
import json
import re
import secrets
import uuid
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from typing import Any

from flowforge.binary import resolve_binary_ref, save_binary
from flowforge.expressions import _DateHelper, resolve_value

TRANSFORM_NODE_SPECS: list[dict[str, Any]] = [
    {
        "type": "aggregate",
        "label": "Aggregate",
        "category": "Data",
        "color": "#06b6d4",
        "icon": "Σ",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Combine all incoming items into a single item containing a list of items or extracted field values.",
        "fields": [
            {"name": "output_field", "label": "Output array field name", "kind": "text", "default": "items"},
            {"name": "extract_field", "label": "Optional field to collect (blank = whole items)", "kind": "text", "default": ""},
        ],
    },
    {
        "type": "summarize",
        "label": "Summarize",
        "category": "Data",
        "color": "#0891b2",
        "icon": "📊",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Group items by a field and compute sum, count, avg, min, and max on a numeric field.",
        "fields": [
            {"name": "group_by", "label": "Group by field (blank = all items)", "kind": "text", "default": ""},
            {"name": "value_field", "label": "Numeric field to summarize", "kind": "text", "default": "amount"},
        ],
    },
    {
        "type": "sort_items",
        "label": "Sort",
        "category": "Data",
        "color": "#0284c7",
        "icon": "⇅",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Sort items ascending or descending by any field (numeric-aware).",
        "fields": [
            {"name": "field", "label": "Field name to sort by", "kind": "text", "default": "amount"},
            {"name": "order", "label": "Order", "kind": "select", "options": ["asc", "desc"], "default": "desc"},
        ],
    },
    {
        "type": "limit_items",
        "label": "Limit",
        "category": "Data",
        "color": "#0ea5e9",
        "icon": "⫶",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Keep only the first N items (with optional offset).",
        "fields": [
            {"name": "limit", "label": "Max items", "kind": "number", "default": 10},
            {"name": "offset", "label": "Skip first N items", "kind": "number", "default": 0},
        ],
    },
    {
        "type": "remove_duplicates",
        "label": "Remove Duplicates",
        "category": "Data",
        "color": "#2563eb",
        "icon": "⊘",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Remove duplicate items using one or more comma-separated key fields.",
        "fields": [
            {"name": "fields", "label": "Key fields (comma-separated, blank = whole item)", "kind": "text", "default": "id"},
        ],
    },
    {
        "type": "rename_keys",
        "label": "Rename Keys",
        "category": "Data",
        "color": "#4f46e5",
        "icon": "Aa",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Rename fields in every item using a JSON mapping.",
        "fields": [
            {"name": "mapping", "label": "Rename map (JSON {\"old\": \"new\"})", "kind": "json", "default": '{"amount": "total_zar"}'},
        ],
    },
    {
        "type": "compare_datasets",
        "label": "Compare Datasets",
        "category": "Data",
        "color": "#7c3aed",
        "icon": "⇔",
        "inputs": ["main"],
        "outputs": ["in_a_only", "in_b_only", "same", "different"],
        "description": "Reconcile two record lists by key into in_a_only, in_b_only, same, and different ports.",
        "fields": [
            {"name": "dataset_a", "label": "Dataset A expression (list)", "kind": "text", "default": "{{ $json.dataset_a }}"},
            {"name": "dataset_b", "label": "Dataset B expression (list)", "kind": "text", "default": "{{ $json.dataset_b }}"},
            {"name": "key_field", "label": "Match key field", "kind": "text", "default": "id"},
        ],
    },
    {
        "type": "date_time",
        "label": "Date & Time",
        "category": "Data",
        "color": "#0d9488",
        "icon": "📅",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Add/subtract days or hours, format dates, or compute day differences.",
        "fields": [
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["format", "add", "subtract", "diff_days"], "default": "add"},
            {"name": "date_expr", "label": "Input date (expression or blank for now)", "kind": "text", "default": "{{ $now }}"},
            {"name": "compare_expr", "label": "Second date (for diff_days)", "kind": "text", "default": ""},
            {"name": "days", "label": "Days", "kind": "number", "default": 7},
            {"name": "hours", "label": "Hours", "kind": "number", "default": 0},
            {"name": "format", "label": "Output format", "kind": "text", "default": "YYYY-MM-DD"},
            {"name": "output_field", "label": "Output field name", "kind": "text", "default": "date_result"},
        ],
    },
    {
        "type": "crypto_hash",
        "label": "Crypto / Hash",
        "category": "Data",
        "color": "#64748b",
        "icon": "🔐",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Compute SHA-256/SHA-512/MD5 hashes, HMAC-SHA256 signatures, Base64 encode/decode, or UUIDs.",
        "fields": [
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["sha256", "sha512", "md5", "hmac_sha256", "base64_encode", "base64_decode", "uuid"], "default": "sha256"},
            {"name": "value", "label": "Input value / expression", "kind": "text", "default": "{{ $json }}"},
            {"name": "secret", "label": "Secret (for hmac_sha256)", "kind": "text", "default": ""},
            {"name": "output_field", "label": "Output field name", "kind": "text", "default": "hash"},
        ],
    },
    {
        "type": "html_extract",
        "label": "HTML Extract",
        "category": "Data",
        "color": "#ea580c",
        "icon": "🏷",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Extract text or attributes from HTML using tag, .class, #id, or tag.class selectors.",
        "fields": [
            {"name": "html", "label": "HTML source expression", "kind": "textarea", "default": "{{ $json.html }}"},
            {"name": "selector", "label": "CSS selector (e.g. h1, .price, #total, a)", "kind": "text", "default": "h1"},
            {"name": "attribute", "label": "Attribute (blank = inner text, e.g. href)", "kind": "text", "default": ""},
            {"name": "output_field", "label": "Output field name", "kind": "text", "default": "extracted"},
        ],
    },
    {
        "type": "xml_json",
        "label": "XML ↔ JSON",
        "category": "Data",
        "color": "#d97706",
        "icon": "⟨⟩",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Convert XML text into structured JSON dicts or serialize JSON items into XML.",
        "fields": [
            {"name": "mode", "label": "Direction", "kind": "select", "options": ["xml_to_json", "json_to_xml"], "default": "xml_to_json"},
            {"name": "source", "label": "XML string expression (for xml_to_json)", "kind": "textarea", "default": "{{ $json.xml }}"},
            {"name": "root_tag", "label": "Root XML tag (for json_to_xml)", "kind": "text", "default": "record"},
        ],
    },
    {
        "type": "markdown_html",
        "label": "Markdown ↔ HTML",
        "category": "Data",
        "color": "#ca8a04",
        "icon": "M↓",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Convert Markdown to clean HTML or strip HTML into readable Markdown.",
        "fields": [
            {"name": "mode", "label": "Direction", "kind": "select", "options": ["markdown_to_html", "html_to_markdown"], "default": "markdown_to_html"},
            {"name": "source", "label": "Input text expression", "kind": "textarea", "default": "{{ $json.markdown }}"},
            {"name": "output_field", "label": "Output field name", "kind": "text", "default": "html"},
        ],
    },
    {
        "type": "edit_image",
        "label": "Edit Image",
        "category": "Data",
        "color": "#db2777",
        "icon": "🖼",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Resize, convert (PNG/JPEG/WEBP), rotate, grayscale, or inspect binary images via Pillow.",
        "fields": [
            {"name": "operation", "label": "Operation", "kind": "select", "options": ["resize", "convert", "grayscale", "rotate", "info"], "default": "resize"},
            {"name": "binary_property", "label": "Binary property", "kind": "text", "default": "data"},
            {"name": "width", "label": "Width px (resize)", "kind": "number", "default": 400},
            {"name": "height", "label": "Height px (resize)", "kind": "number", "default": 300},
            {"name": "angle", "label": "Angle degrees (rotate)", "kind": "number", "default": 90},
            {"name": "format", "label": "Target format", "kind": "select", "options": ["PNG", "JPEG", "WEBP"], "default": "PNG"},
        ],
    },
    {
        "type": "no_op",
        "label": "No Operation",
        "category": "Logic",
        "color": "#475569",
        "icon": "○",
        "inputs": ["main"],
        "outputs": ["main"],
        "description": "Pass items through unchanged — handy for branch joining, labels, or pinning test data.",
        "fields": [],
    },
    {
        "type": "stop_and_error",
        "label": "Stop and Error",
        "category": "Logic",
        "color": "#dc2626",
        "icon": "⛔",
        "inputs": ["main"],
        "outputs": ["main", "error"],
        "description": "Intentionally fail the workflow with a custom expression message (triggers Error Workflow).",
        "fields": [
            {"name": "message", "label": "Error message (supports {{ $json... }})", "kind": "text", "default": "Stopped by workflow guard: {{ $json }}"},
        ],
    },
]

TRANSFORM_TYPES = {s["type"] for s in TRANSFORM_NODE_SPECS}


class _SimpleSelectorParser(HTMLParser):
    def __init__(self, tag: str | None, cls: str | None, el_id: str | None, attr: str | None) -> None:
        super().__init__()
        self._tag = tag.lower() if tag else None
        self._cls = cls
        self._id = el_id
        self._attr = attr
        self._depth = 0
        self._capturing = False
        self._buf: list[str] = []
        self.matches: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        adict = {k.lower(): (v or "") for k, v in attrs}
        if self._capturing:
            self._depth += 1
            return
        t_ok = self._tag is None or tag.lower() == self._tag
        c_ok = self._cls is None or self._cls in adict.get("class", "").split()
        i_ok = self._id is None or adict.get("id") == self._id
        if t_ok and c_ok and i_ok:
            if self._attr:
                val = adict.get(self._attr.lower())
                if val is not None:
                    self.matches.append(val)
            else:
                self._capturing = True
                self._depth = 1
                self._buf = []

    def handle_data(self, data: str) -> None:
        if self._capturing:
            self._buf.append(data)

    def handle_endtag(self, tag: str) -> None:
        if self._capturing:
            self._depth -= 1
            if self._depth <= 0:
                self._capturing = False
                self.matches.append("".join(self._buf).strip())


def _extract_html(html_str: str, selector: str, attribute: str = "") -> list[str]:
    sel = selector.strip()
    tag: str | None = None
    cls: str | None = None
    el_id: str | None = None
    if "#" in sel:
        parts = sel.split("#", 1)
        tag = parts[0] or None
        el_id = parts[1]
    elif "." in sel:
        parts = sel.split(".", 1)
        tag = parts[0] or None
        cls = parts[1]
    else:
        tag = sel or None
    parser = _SimpleSelectorParser(tag, cls, el_id, attribute.strip() or None)
    parser.feed(html_str)
    return parser.matches


def _xml_elem_to_dict(elem: ET.Element) -> Any:
    children = list(elem)
    if not children and not elem.attrib:
        return (elem.text or "").strip()
    out: dict[str, Any] = {}
    for k, v in elem.attrib.items():
        out[f"@{k}"] = v
    for ch in children:
        val = _xml_elem_to_dict(ch)
        if ch.tag in out:
            if not isinstance(out[ch.tag], list):
                out[ch.tag] = [out[ch.tag]]
            out[ch.tag].append(val)
        else:
            out[ch.tag] = val
    txt = (elem.text or "").strip()
    if txt:
        out["#text"] = txt
    return out


def _dict_to_xml_elem(tag: str, val: Any) -> ET.Element:
    el = ET.Element(tag)
    if isinstance(val, dict):
        for k, v in val.items():
            if k.startswith("@"):
                el.set(k[1:], str(v))
            elif k == "#text":
                el.text = str(v)
            elif isinstance(v, list):
                for item in v:
                    el.append(_dict_to_xml_elem(k, item))
            else:
                el.append(_dict_to_xml_elem(k, v))
    elif isinstance(val, list):
        for item in val:
            el.append(_dict_to_xml_elem("item", item))
    else:
        el.text = "" if val is None else str(val)
    return el


def _md_to_html(md: str) -> str:
    lines = md.splitlines()
    out: list[str] = []
    in_ul = False

    def _inline(s: str) -> str:
        s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
        s = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", s)
        s = re.sub(r"\*([^*]+)\*", r"<em>\1</em>", s)
        s = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r'<a href="\2">\1</a>', s)
        return s

    for line in lines:
        s = line.strip()
        if not s:
            if in_ul:
                out.append("</ul>")
                in_ul = False
            continue
        if s.startswith("- ") or s.startswith("* "):
            if not in_ul:
                out.append("<ul>")
                in_ul = True
            out.append(f"<li>{_inline(s[2:])}</li>")
        else:
            if in_ul:
                out.append("</ul>")
                in_ul = False
            m = re.match(r"^(#{1,6})\s+(.*)$", s)
            if m:
                lvl = len(m.group(1))
                out.append(f"<h{lvl}>{_inline(m.group(2))}</h{lvl}>")
            else:
                out.append(f"<p>{_inline(s)}</p>")
    if in_ul:
        out.append("</ul>")
    return "\n".join(out)


def _html_to_md(html_str: str) -> str:
    txt = re.sub(r"<h([1-6])[^>]*>(.*?)</h\1>", lambda m: "#" * int(m.group(1)) + " " + m.group(2) + "\n", html_str, flags=re.I | re.S)
    txt = re.sub(r"<strong[^>]*>(.*?)</strong>", r"**\1**", txt, flags=re.I | re.S)
    txt = re.sub(r"<b[^>]*>(.*?)</b>", r"**\1**", txt, flags=re.I | re.S)
    txt = re.sub(r"<em[^>]*>(.*?)</em>", r"*\1*", txt, flags=re.I | re.S)
    txt = re.sub(r"<li[^>]*>(.*?)</li>", r"- \1\n", txt, flags=re.I | re.S)
    txt = re.sub(r"<p[^>]*>(.*?)</p>", r"\1\n\n", txt, flags=re.I | re.S)
    txt = re.sub(r"<[^>]+>", "", txt)
    return re.sub(r"\n{3,}", "\n\n", txt).strip()


def execute_transform_node(
    node: dict[str, Any],
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    secrets_map: dict[str, str],
    *,
    workflow: dict[str, Any] | None = None,
    execution_id: str = "",
) -> dict[str, list[dict[str, Any]]]:
    """Execute any B2 data transformation node."""
    ntype = node["type"]
    cfg = node.get("config") or {}

    def _res(val: Any, item: dict[str, Any], idx: int = 0, field_name: str = "") -> Any:
        return resolve_value(
            val, item, node_outputs, secrets_map, items=items, run_index=idx, workflow=workflow, execution_id=execution_id, field_name=field_name
        )

    if ntype == "no_op":
        return {"main": list(items)}

    if ntype == "stop_and_error":
        first = items[0] if items else {}
        msg = str(_res(cfg.get("message", "Workflow stopped with error"), first, 0, "message"))
        raise RuntimeError(msg)

    if ntype == "aggregate":
        out_field = str(cfg.get("output_field") or "items").strip()
        extract = str(cfg.get("extract_field") or "").strip()
        collected = [it.get(extract) for it in items] if extract else list(items)
        return {"main": [{out_field: collected, "count": len(collected)}]}

    if ntype == "summarize":
        gfield = str(cfg.get("group_by") or "").strip()
        vfield = str(cfg.get("value_field") or "amount").strip()
        groups: dict[Any, list[dict[str, Any]]] = defaultdict(list)
        for it in items:
            groups[it.get(gfield, "_all") if gfield else "_all"].append(it)
        out = []
        for gval, rows in groups.items():
            nums = []
            for r in rows:
                try:
                    if r.get(vfield) is not None and r.get(vfield) != "":
                        nums.append(float(r[vfield]))
                except (TypeError, ValueError):
                    pass
            rec: dict[str, Any] = {
                "count": len(rows),
                "sum": round(sum(nums), 6) if nums else 0.0,
                "avg": round(sum(nums) / len(nums), 6) if nums else 0.0,
                "min": min(nums) if nums else None,
                "max": max(nums) if nums else None,
            }
            if gfield:
                rec[gfield] = gval
            out.append(rec)
        return {"main": out}

    if ntype == "sort_items":
        field = str(cfg.get("field") or "").strip()
        desc = str(cfg.get("order") or "asc").lower() == "desc"

        def _sort_key(it: dict[str, Any]):
            v = it.get(field)
            if v is None:
                return (2, 0.0, "")
            try:
                return (0, float(v), "")
            except (TypeError, ValueError):
                return (1, 0.0, str(v).lower())

        return {"main": sorted(items, key=_sort_key, reverse=desc)}

    if ntype == "limit_items":
        lim = max(0, int(cfg.get("limit") or 10))
        off = max(0, int(cfg.get("offset") or 0))
        return {"main": items[off : off + lim]}

    if ntype == "remove_duplicates":
        raw_fields = str(cfg.get("fields") or "").strip()
        fnames = [f.strip() for f in raw_fields.split(",") if f.strip()]
        seen: set[str] = set()
        out = []
        for it in items:
            sig = json.dumps([it.get(f) for f in fnames], sort_keys=True, default=str) if fnames else json.dumps(it, sort_keys=True, default=str)
            if sig not in seen:
                seen.add(sig)
                out.append(it)
        return {"main": out}

    if ntype == "rename_keys":
        raw_map = cfg.get("mapping", "{}")
        kmap = json.loads(raw_map) if isinstance(raw_map, str) else (raw_map or {})
        out = []
        for it in items:
            out.append({kmap.get(k, k): v for k, v in it.items()})
        return {"main": out}

    if ntype == "compare_datasets":
        first = items[0] if items else {}
        ds_a = _res(cfg.get("dataset_a", "{{ $json.dataset_a }}"), first, 0, "dataset_a")
        ds_b = _res(cfg.get("dataset_b", "{{ $json.dataset_b }}"), first, 0, "dataset_b")
        key = str(cfg.get("key_field") or "id").strip()
        map_a = {str(r.get(key)): r for r in (ds_a or []) if isinstance(r, dict)}
        map_b = {str(r.get(key)): r for r in (ds_b or []) if isinstance(r, dict)}
        in_a, in_b, same, diff = [], [], [], []
        for k, ra in map_a.items():
            if k not in map_b:
                in_a.append(ra)
            elif ra == map_b[k]:
                same.append(ra)
            else:
                diff.append({key: ra.get(key), "a": ra, "b": map_b[k]})
        for k, rb in map_b.items():
            if k not in map_a:
                in_b.append(rb)
        return {"in_a_only": in_a, "in_b_only": in_b, "same": same, "different": diff}

    if ntype == "date_time":
        op = str(cfg.get("operation") or "format").lower()
        days = float(cfg.get("days") or 0)
        hours = float(cfg.get("hours") or 0)
        fmt = str(cfg.get("format") or "YYYY-MM-DD")
        out_field = str(cfg.get("output_field") or "date_result").strip()
        out = []
        for idx, it in enumerate(items):
            d_raw = _res(cfg.get("date_expr", "{{ $now }}"), it, idx, "date_expr")
            dh = _DateHelper(d_raw if d_raw else None)
            if op == "add":
                val: Any = dh.plus(days=days, hours=hours).format(fmt)
            elif op == "subtract":
                val = dh.minus(days=days, hours=hours).format(fmt)
            elif op == "diff_days":
                c_raw = _res(cfg.get("compare_expr", ""), it, idx, "compare_expr")
                dh2 = _DateHelper(c_raw if c_raw else None)
                val = round((dh2._dt - dh._dt).total_seconds() / 86400.0, 4)
            else:
                val = dh.format(fmt)
            out.append({**it, out_field: val})
        return {"main": out}

    if ntype == "crypto_hash":
        op = str(cfg.get("operation") or "sha256").lower()
        out_field = str(cfg.get("output_field") or "hash").strip()
        out = []
        for idx, it in enumerate(items):
            raw_v = _res(cfg.get("value", "{{ $json }}"), it, idx, "value")
            text = json.dumps(raw_v, sort_keys=True, default=str) if isinstance(raw_v, (dict, list)) else str(raw_v or "")
            if op == "sha256":
                res = hashlib.sha256(text.encode("utf-8")).hexdigest()
            elif op == "sha512":
                res = hashlib.sha512(text.encode("utf-8")).hexdigest()
            elif op == "md5":
                res = hashlib.md5(text.encode("utf-8")).hexdigest()
            elif op == "hmac_sha256":
                sec = str(_res(cfg.get("secret", ""), it, idx, "secret"))
                res = hmac.new(sec.encode("utf-8"), text.encode("utf-8"), hashlib.sha256).hexdigest()
            elif op == "base64_encode":
                res = base64.b64encode(text.encode("utf-8")).decode("ascii")
            elif op == "base64_decode":
                res = base64.b64decode(text.encode("ascii")).decode("utf-8", errors="replace")
            elif op == "uuid":
                res = str(uuid.uuid4())
            else:
                res = secrets.token_hex(16)
            out.append({**it, out_field: res})
        return {"main": out}

    if ntype == "html_extract":
        sel = str(cfg.get("selector") or "h1")
        attr = str(cfg.get("attribute") or "")
        out_field = str(cfg.get("output_field") or "extracted").strip()
        out = []
        for idx, it in enumerate(items):
            raw_html = str(_res(cfg.get("html", "{{ $json.html }}"), it, idx, "html") or "")
            out.append({**it, out_field: _extract_html(raw_html, sel, attr)})
        return {"main": out}

    if ntype == "xml_json":
        mode = str(cfg.get("mode") or "xml_to_json")
        root_tag = str(cfg.get("root_tag") or "record").strip() or "record"
        out = []
        for idx, it in enumerate(items):
            if mode == "xml_to_json":
                src = str(_res(cfg.get("source", "{{ $json.xml }}"), it, idx, "source") or "").strip()
                root = ET.fromstring(src)
                out.append({root.tag: _xml_elem_to_dict(root)})
            else:
                clean = {k: v for k, v in it.items() if k != "binary"}
                el = _dict_to_xml_elem(root_tag, clean)
                out.append({**it, "xml": ET.tostring(el, encoding="unicode")})
        return {"main": out}

    if ntype == "markdown_html":
        mode = str(cfg.get("mode") or "markdown_to_html")
        out_field = str(cfg.get("output_field") or "html").strip()
        out = []
        for idx, it in enumerate(items):
            src = str(_res(cfg.get("source", "{{ $json.markdown }}"), it, idx, "source") or "")
            res = _md_to_html(src) if mode == "markdown_to_html" else _html_to_md(src)
            out.append({**it, out_field: res})
        return {"main": out}

    if ntype == "edit_image":
        from PIL import Image

        op = str(cfg.get("operation") or "resize").lower()
        bprop = str(cfg.get("binary_property") or "data").strip()
        target_fmt = str(cfg.get("format") or "PNG").upper()
        out = []
        for it in items:
            bmeta = (it.get("binary") or {}).get(bprop)
            if not bmeta or not bmeta.get("ref"):
                raise ValueError(f"Edit Image: binary property '{bprop}' not found")
            src = resolve_binary_ref(bmeta["ref"])
            with Image.open(src) as img:
                if op == "info":
                    out.append({**it, "width": img.width, "height": img.height, "image_format": img.format, "mode": img.mode})
                    continue
                worked = img.copy()
                if op == "resize":
                    w = max(1, int(cfg.get("width") or 400))
                    h = max(1, int(cfg.get("height") or 300))
                    worked = worked.resize((w, h))
                elif op == "grayscale":
                    worked = worked.convert("L")
                elif op == "rotate":
                    worked = worked.rotate(float(cfg.get("angle") or 90), expand=True)
                if target_fmt == "JPEG" and worked.mode not in ("RGB", "L"):
                    worked = worked.convert("RGB")
                bio = io.BytesIO()
                worked.save(bio, format=target_fmt)
                ext = "jpg" if target_fmt == "JPEG" else target_fmt.lower()
                mime = f"image/{'jpeg' if target_fmt == 'JPEG' else target_fmt.lower()}"
                new_meta = save_binary(execution_id or "adhoc", bio.getvalue(), f"edited.{ext}", mime)
                out.append({
                    **it,
                    "width": worked.width,
                    "height": worked.height,
                    "image_format": target_fmt,
                    "binary": {**(it.get("binary") or {}), bprop: new_meta},
                })
        return {"main": out}

    raise ValueError(f"Unknown transform node type: {ntype}")
