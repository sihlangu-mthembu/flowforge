"""Strict workflow validator returning structured {node_id, field, problem, fix} errors (422 on save/run)."""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Any

import flowforge.nodes as ff_nodes
from flowforge.expressions import EXPR_RE, validate_expression_template
from flowforge.policy import evaluate_policies


def _is_expr(val: Any) -> bool:
    return isinstance(val, str) and bool(EXPR_RE.search(val))


def _err(node_id: str | None, field: str | None, problem: str, fix: str) -> dict[str, Any]:
    return {"node_id": node_id, "field": field, "problem": problem, "fix": fix}


def is_draft_workflow(wf: dict[str, Any]) -> bool:
    return bool(wf.get("draft") is True or (wf.get("settings") or {}).get("draft") is True)


def validate_workflow(wf: dict[str, Any], *, for_run: bool = False, store: Any = None) -> list[dict[str, Any]]:
    """Validate workflow structure, node types, config fields/types/enums, expressions, edges, and cycles."""
    errors: list[dict[str, Any]] = []

    if for_run and is_draft_workflow(wf):
        errors.append(
            _err(
                None,
                "draft",
                "Workflow is marked as draft and cannot be executed.",
                "Fix any validation errors and save the workflow with draft=false before running.",
            )
        )

    nodes = wf.get("nodes")
    edges = wf.get("edges")
    if not isinstance(nodes, list):
        errors.append(_err(None, "nodes", "Workflow 'nodes' must be a list.", "Provide a JSON array of node objects."))
        return errors
    if edges is not None and not isinstance(edges, list):
        errors.append(_err(None, "edges", "Workflow 'edges' must be a list.", "Provide a JSON array of edge objects."))
        edges = []
    edges = edges or []

    by_id: dict[str, dict[str, Any]] = {}
    for idx, node in enumerate(nodes):
        if not isinstance(node, dict):
            errors.append(_err(None, f"nodes[{idx}]", "Node entry must be a JSON object.", "Provide {id, type, name, config}."))
            continue
        nid = str(node.get("id") or "").strip()
        if not nid:
            errors.append(_err(None, f"nodes[{idx}].id", "Node is missing a non-empty 'id'.", "Set a unique string 'id' (e.g. 'n1')."))
            continue
        if nid in by_id:
            errors.append(_err(nid, "id", f"Duplicate node id '{nid}'.", "Use a distinct 'id' for each node."))
            continue
        by_id[nid] = node

        ntype = str(node.get("type") or "").strip()
        if not ntype:
            errors.append(_err(nid, "type", "Node is missing 'type'.", "Set 'type' to a valid node type from GET /api/nodes."))
            continue
        spec = ff_nodes.NODE_BY_TYPE.get(ntype)
        if not spec:
            errors.append(
                _err(
                    nid,
                    "type",
                    f"Unknown node type '{ntype}'.",
                    "Call GET /api/nodes or MCP list_nodes and choose a supported node type.",
                )
            )
            continue

        cfg = node.get("config")
        if cfg is None:
            cfg = {}
        elif not isinstance(cfg, dict):
            errors.append(_err(nid, "config", "Node 'config' must be an object.", "Pass a JSON object mapping field names to values."))
            continue

        fields = spec.get("fields") or []
        fields_by_name = {f["name"]: f for f in fields if isinstance(f, dict) and f.get("name")}
        # Allow a few universally supported engine execution keys if placed in config for backwards compat
        engine_compat_keys = {"retries", "retry_delay_s", "continue_on_fail", "always_output_data", "execute_once", "run_mode", "timeout_s", "idempotency_key"}

        # Unknown config keys
        for k in cfg.keys():
            if k not in fields_by_name and k not in engine_compat_keys:
                allowed = sorted(fields_by_name.keys())
                errors.append(
                    _err(
                        nid,
                        f"config.{k}",
                        f"Unknown config field '{k}' on node type '{ntype}'.",
                        f"Remove '{k}' or use one of the allowed fields: {allowed}.",
                    )
                )

        # Required, type, enum, JSON & expression checks
        for fname, fspec in fields_by_name.items():
            kind = str(fspec.get("kind") or "text")
            is_req = bool(fspec.get("required", False))
            has_val = fname in cfg and cfg[fname] is not None and cfg[fname] != ""
            if is_req and not has_val and fspec.get("default") in (None, ""):
                errors.append(
                    _err(
                        nid,
                        f"config.{fname}",
                        f"Missing required field '{fname}' on node '{nid}' ({ntype}).",
                        f"Set config.{fname} ({fspec.get('label') or kind}).",
                    )
                )
                continue

            if fname not in cfg or cfg[fname] is None:
                continue
            val = cfg[fname]

            # Type validation
            if kind == "boolean":
                if not isinstance(val, bool) and not _is_expr(val):
                    errors.append(
                        _err(
                            nid,
                            f"config.{fname}",
                            f"Field '{fname}' must be a boolean, got {type(val).__name__}.",
                            f"Set config.{fname} to true or false.",
                        )
                    )
            elif kind == "number":
                if isinstance(val, bool):
                    errors.append(
                        _err(
                            nid,
                            f"config.{fname}",
                            f"Field '{fname}' must be a number, got boolean.",
                            f"Set config.{fname} to a numeric value.",
                        )
                    )
                elif isinstance(val, str):
                    s = val.strip()
                    if s and not _is_expr(s):
                        try:
                            float(s)
                        except ValueError:
                            errors.append(
                                _err(
                                    nid,
                                    f"config.{fname}",
                                    f"Field '{fname}' must be numeric, got {val!r}.",
                                    f"Provide a number or a {{{{ ... }}}} expression for config.{fname}.",
                                )
                            )
                elif not isinstance(val, (int, float)):
                    errors.append(
                        _err(
                            nid,
                            f"config.{fname}",
                            f"Field '{fname}' must be a number, got {type(val).__name__}.",
                            f"Provide a number for config.{fname}.",
                        )
                    )
            elif kind == "select":
                opts = list(fspec.get("options") or [])
                if opts and isinstance(val, str) and val != "" and not _is_expr(val) and val not in opts:
                    errors.append(
                        _err(
                            nid,
                            f"config.{fname}",
                            f"Invalid select value {val!r} for '{fname}' on '{ntype}'.",
                            f"Choose one of: {opts}.",
                        )
                    )
                elif opts and not isinstance(val, str):
                    errors.append(
                        _err(
                            nid,
                            f"config.{fname}",
                            f"Field '{fname}' must be a string option, got {type(val).__name__}.",
                            f"Choose one of: {opts}.",
                        )
                    )
            elif kind == "json":
                if isinstance(val, str) and val.strip() and not (
                    val.strip().startswith("{{") and val.strip().endswith("}}")
                ):
                    try:
                        json.loads(val)
                    except ValueError as exc:
                        errors.append(
                            _err(
                                nid,
                                f"config.{fname}",
                                f"Invalid JSON in field '{fname}': {exc.msg}.",
                                f"Provide valid JSON (or a dict/list) for config.{fname}.",
                            )
                        )
                elif not isinstance(val, (str, dict, list)):
                    errors.append(
                        _err(
                            nid,
                            f"config.{fname}",
                            f"Field '{fname}' must be JSON string, object, or array; got {type(val).__name__}.",
                            f"Pass a JSON string, object, or array for config.{fname}.",
                        )
                    )
            elif kind in ("text", "textarea", "code"):
                if not isinstance(val, (str, int, float)):
                    errors.append(
                        _err(
                            nid,
                            f"config.{fname}",
                            f"Field '{fname}' must be a string, got {type(val).__name__}.",
                            f"Pass a string value for config.{fname}.",
                        )
                    )

            # Expression syntax check (skip code_python/SQL; for JSON strings validate parsed leaf values so nested `}}` doesn't false-positive)
            if kind != "code":
                expr_target = val
                if kind == "json" and isinstance(val, str) and val.strip() and not (
                    val.strip().startswith("{{") and val.strip().endswith("}}")
                ):
                    try:
                        expr_target = json.loads(val)
                    except ValueError:
                        expr_target = None  # already reported as invalid JSON above
                if expr_target is not None:
                    for expr_err in validate_expression_template(expr_target):
                        errors.append(
                            _err(
                                nid,
                                f"config.{fname}",
                                expr_err,
                                f"Fix the {{{{ ... }}}} expression syntax in config.{fname}.",
                            )
                        )

    # Edge validation & cycle check
    indeg: dict[str, int] = {nid: 0 for nid in by_id}
    adj: dict[str, list[str]] = defaultdict(list)

    for eidx, edge in enumerate(edges):
        if not isinstance(edge, dict):
            errors.append(_err(None, f"edges[{eidx}]", "Edge entry must be a JSON object.", "Provide {source, target, sourceHandle}."))
            continue
        src = str(edge.get("source") or "").strip()
        dst = str(edge.get("target") or "").strip()
        handle = str(edge.get("sourceHandle") or "main").strip()

        if not src or src not in by_id:
            errors.append(
                _err(
                    src or None,
                    f"edges[{eidx}].source",
                    f"Edge references missing source node '{src}'.",
                    "Point edge.source to an existing node id in workflow.nodes.",
                )
            )
            continue
        if not dst or dst not in by_id:
            errors.append(
                _err(
                    src,
                    f"edges[{eidx}].target",
                    f"Edge from '{src}' references missing target node '{dst}'.",
                    "Point edge.target to an existing node id in workflow.nodes.",
                )
            )
            continue

        src_type = by_id[src].get("type", "")
        src_spec = ff_nodes.NODE_BY_TYPE.get(src_type)
        if src_spec:
            valid_outs = list(src_spec.get("outputs") or ["main"])
            if handle not in valid_outs:
                errors.append(
                    _err(
                        src,
                        f"edges[{eidx}].sourceHandle",
                        f"Unknown output port '{handle}' on node '{src}' ({src_type}).",
                        f"Use one of the declared output ports for '{src_type}': {valid_outs}.",
                    )
                )

        # Ignore back-edges inside explicit loop regions if present
        if not edge.get("loop_back"):
            adj[src].append(dst)
            indeg[dst] += 1

    # Cycle detection (Kahn's algorithm)
    ready = [nid for nid, d in indeg.items() if d == 0]
    visited = 0
    while ready:
        cur = ready.pop()
        visited += 1
        for nxt in adj[cur]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                ready.append(nxt)

    if visited != len(by_id):
        cycle_nodes = sorted(nid for nid, d in indeg.items() if d > 0)
        errors.append(
            _err(
                cycle_nodes[0] if cycle_nodes else None,
                "edges",
                f"Workflow contains a cycle involving nodes {cycle_nodes}.",
                "Remove the cyclic edge so the graph is a DAG (or use Loop / Paginate for iteration).",
            )
        )

    # E12: Typed sub-workflow contract check when store is provided
    if store is not None:
        for nid, node in by_id.items():
            if node.get("type") not in ("sub_workflow", "parallel_map"):
                continue
            cfg = node.get("config") or {}
            target_id = str(cfg.get("workflow_id") or "").strip()
            if not target_id:
                continue
            target_wf = store.get_workflow(target_id)
            if not target_wf:
                errors.append(
                    _err(
                        nid,
                        "config.workflow_id",
                        f"Referenced sub-workflow '{target_id}' does not exist.",
                        "Create the target sub-workflow first or fix config.workflow_id.",
                    )
                )
                continue
            in_schema = (target_wf.get("settings") or {}).get("input_schema")
            if isinstance(in_schema, dict) and in_schema.get("required"):
                # Verify static trigger payload provides required fields if direct child of manual_trigger
                parent_ids = [e.get("source") for e in edges if e.get("target") == nid]
                if len(parent_ids) == 1 and parent_ids[0] in by_id and by_id[parent_ids[0]].get("type") == "manual_trigger":
                    raw_pl = (by_id[parent_ids[0]].get("config") or {}).get("payload")
                    if isinstance(raw_pl, str) and raw_pl.strip():
                        try:
                            parsed_pl = json.loads(raw_pl)
                            sample = parsed_pl[0] if isinstance(parsed_pl, list) and parsed_pl else parsed_pl
                            if isinstance(sample, dict):
                                missing_req = [r for r in in_schema["required"] if r not in sample]
                                if missing_req:
                                    errors.append(
                                        _err(
                                            nid,
                                            "config.workflow_id",
                                            f"Typed sub-workflow '{target_id}' requires input fields {missing_req}, missing from upstream trigger payload.",
                                            f"Provide {missing_req} upstream before calling '{target_id}'.",
                                        )
                                    )
                        except ValueError:
                            pass

    # Part 4: Policy-as-Code enforcement (policies.toml) on save & run
    for pv in evaluate_policies(wf):
        errors.append(
            _err(
                pv.get("node_id"),
                pv.get("field"),
                pv["problem"],
                pv["fix"],
            )
        )

    return errors
