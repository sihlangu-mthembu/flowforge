"""Structured workflow version diffing (nodes, edges, config & metadata changes)."""

from __future__ import annotations

from typing import Any


def _edge_key(e: dict[str, Any]) -> tuple[str, str, str]:
    return (str(e.get("source") or ""), str(e.get("sourceHandle") or "main"), str(e.get("target") or ""))


def diff_workflow_versions(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    """Compare two canonical workflow snapshots and return structured node, edge, and config diffs."""
    b_nodes = {n["id"]: n for n in (before.get("nodes") or []) if isinstance(n, dict) and n.get("id")}
    a_nodes = {n["id"]: n for n in (after.get("nodes") or []) if isinstance(n, dict) and n.get("id")}

    nodes_added = [
        {"id": nid, "type": a_nodes[nid].get("type"), "name": a_nodes[nid].get("name")}
        for nid in sorted(set(a_nodes) - set(b_nodes))
    ]
    nodes_removed = [
        {"id": nid, "type": b_nodes[nid].get("type"), "name": b_nodes[nid].get("name")}
        for nid in sorted(set(b_nodes) - set(a_nodes))
    ]
    nodes_modified: list[dict[str, Any]] = []
    for nid in sorted(set(b_nodes) & set(a_nodes)):
        bn, an = b_nodes[nid], a_nodes[nid]
        b_cfg = bn.get("config") or {}
        a_cfg = an.get("config") or {}
        cfg_changes: dict[str, dict[str, Any]] = {}
        for k in sorted(set(b_cfg) | set(a_cfg)):
            if b_cfg.get(k) != a_cfg.get(k):
                cfg_changes[k] = {"before": b_cfg.get(k), "after": a_cfg.get(k)}

        prop_changes: dict[str, dict[str, Any]] = {}
        for k in ("name", "type", "settings", "pinned_output"):
            if bn.get(k) != an.get(k):
                prop_changes[k] = {"before": bn.get(k), "after": an.get(k)}

        if cfg_changes or prop_changes:
            nodes_modified.append(
                {
                    "id": nid,
                    "name": an.get("name") or bn.get("name"),
                    "type": an.get("type") or bn.get("type"),
                    "config_changes": cfg_changes,
                    "property_changes": prop_changes,
                }
            )

    b_edges = {_edge_key(e): e for e in (before.get("edges") or []) if isinstance(e, dict)}
    a_edges = {_edge_key(e): e for e in (after.get("edges") or []) if isinstance(e, dict)}
    edges_added = [
        {"source": k[0], "sourceHandle": k[1], "target": k[2]}
        for k in sorted(set(a_edges) - set(b_edges))
    ]
    edges_removed = [
        {"source": k[0], "sourceHandle": k[1], "target": k[2]}
        for k in sorted(set(b_edges) - set(a_edges))
    ]

    metadata_changes: dict[str, dict[str, Any]] = {}
    for k in ("name", "description", "active", "settings"):
        if before.get(k) != after.get(k):
            metadata_changes[k] = {"before": before.get(k), "after": after.get(k)}

    parts = []
    if nodes_added:
        parts.append(f"+{len(nodes_added)} node(s)")
    if nodes_removed:
        parts.append(f"-{len(nodes_removed)} node(s)")
    if nodes_modified:
        parts.append(f"~{len(nodes_modified)} node(s) modified")
    if edges_added:
        parts.append(f"+{len(edges_added)} edge(s)")
    if edges_removed:
        parts.append(f"-{len(edges_removed)} edge(s)")
    if metadata_changes:
        parts.append(f"metadata: {', '.join(sorted(metadata_changes))}")

    return {
        "has_changes": bool(parts),
        "summary": ", ".join(parts) or "No changes",
        "nodes_added": nodes_added,
        "nodes_removed": nodes_removed,
        "nodes_modified": nodes_modified,
        "edges_added": edges_added,
        "edges_removed": edges_removed,
        "metadata_changes": metadata_changes,
    }
