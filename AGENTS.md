# AGENTS.md — AI-Directed Building & Contribution Guide for FlowForge

This document is the authoritative contract for AI coding agents and MCP clients authoring, reviewing, or extending **FlowForge**.

---

## Core Governance Rule (Non-Negotiable)

> **Never route AI output (`ai_llm`, `ai_agent`, `structured_extract`, `rag_answer`) to an outbound node (`smtp_send`, `notify_webhook`, `ms_graph`, `google_workspace`, `http_request` POST/PUT/DELETE, or side-effect `run_tool`) without a deterministic check node (`structured_extract` `auto` port, `rag_answer` `auto` port, `guardrails` `pass` port) or a `human_approval` gate in between.**

All checking nodes and tools must **fail safe**: empty, missing, or unparseable input MUST route to `warn`, `flag`, `review`, or `error` — **never** `ok` / `auto` / `pass`.

---

## 1. Workflow JSON Format

Every FlowForge workflow is a JSON object validated strictly on save (`POST /api/workflows`, `PUT /api/workflows/{id}`) and run:

```json
{
  "id": "wf_example",
  "name": "Invoice Verification Flow",
  "description": "Validates extracted invoice fields before notification",
  "active": false,
  "draft": false,
  "mcp_exposed": false,
  "settings": {
    "max_concurrency": 4,
    "run_timeout_s": 120,
    "error_workflow_id": "",
    "minutes_saved_per_run": 10,
    "allowed_hosts": []
  },
  "nodes": [
    {
      "id": "n1",
      "type": "webhook_trigger",
      "name": "Incoming Invoice",
      "x": 60,
      "y": 180,
      "config": {
        "sample_payload": "{\"supplier\": \"Acme\", \"subtotal\": 1000, \"vat\": 150, \"total\": 1150}",
        "allowed_methods": "POST",
        "webhook_secret": "{{ $secret.WEBHOOK_SECRET }}",
        "public": false
      }
    },
    {
      "id": "n2",
      "type": "set_fields",
      "name": "Compute Total",
      "x": 350,
      "y": 180,
      "config": {
        "fields": "{\"checked_total\": \"{{ $json.subtotal + $json.vat }}\"}",
        "keep_existing": true
      }
    }
  ],
  "edges": [
    {
      "id": "e1",
      "source": "n1",
      "sourceHandle": "main",
      "target": "n2",
      "targetHandle": "main"
    }
  ]
}
```

### Strict Validation Rules (`422 Unprocessable Entity`)
- Unknown node `type`, unknown or wrong-typed `config` fields, invalid `select` options, malformed JSON fields, unparseable `{{ ... }}` expressions, edges referencing missing nodes or undeclared `sourceHandle` ports, and graph cycles are rejected with HTTP `422` and a list of `{node_id, field, problem, fix}`.
- Set `"draft": true` to save work-in-progress workflows that are incomplete. Draft workflows can **never** be executed until saved with `"draft": false` and zero validation errors.
- Always fetch the live schema before writing a node: `GET /api/nodes/{type}/schema` (or MCP `get_node_schema`). Human-readable auto-generated docs live at `GET /docs/nodes`.

---

## 2. Expression Syntax (`{{ ... }}`)

Powered by `simpleeval` + `jmespath` (`flowforge/expressions.py`). Missing paths return `None` safely (never crash).

| Category | Examples |
| --- | --- |
| Current item | `{{ $json.amount * 1.15 }}`, `{{ $json.customer.name }}` |
| Conditionals | `{{ $json.total > 1000 ? 'big' : 'small' }}`, `{{ 'big' if $json.total > 1000 else 'small' }}` |
| All items / upstream nodes | `{{ len($input.all()) }}`, `{{ $node["Extract PDF"].first().text }}`, `{{ $node["Rows"].all() }}` |
| Dates | `{{ $date($now).plus(days=3).format('YYYY-MM-DD') }}`, `{{ $today }}` |
| Helpers | `{{ $jmespath($json, 'items[].total') }}`, `{{ sum([1, 2, 3]) }}`, `{{ upper($json.code) }}`, `{{ get($json, 'a.b', 'fallback') }}`, `{{ coalesce($json.x, 0) }}` |
| Context & Secrets | `{{ $secret.API_KEY }}`, `{{ $env.MY_VAR }}`, `{{ $workflow.id }}`, `{{ $execution.id }}`, `{{ $runIndex }}` |

---

## 3. MCP Authoring Workflow (`POST /mcp`)

Authenticate with `Authorization: Bearer $FLOWFORGE_MCP_TOKEN` and `Content-Type: application/json`:
1. `list_nodes` / `get_node_schema` — discover exact node specs, ports, and example nodes.
2. `validate_workflow` — preflight-check a graph before saving.
3. `create_workflow` / `update_workflow` — strictly validated; every change creates a workflow version AND an `authoring_audit` entry.
4. `lint_workflow` — check for hardcoded secrets, unapproved AI sends, public webhooks, and unchecked empty branches.
5. `simulate_run` — dry-run with zero real side effects; inspect `would_send` and plain-English `narrative`.
6. `get_run` — inspect node results and deterministic `narrative`.
7. `diff_versions` — compare any two workflow versions (nodes, edges, and per-field config diffs) before going live.

Workflows are only exposed as callable MCP tools when `"mcp_exposed": true` is explicitly set.

---

## 4. How to Add a Node or Connector

- **Drop-in Plugin (fastest, zero core edits):** Create `plugins/<name>.py` exporting `NODE_SPEC = {...}` (with `type`, `label`, `category`, `inputs`, `outputs`, `fields`) and `async def execute(node, items, ctx) -> dict[str, list[dict]]`. Reload via `POST /api/plugins/reload`.
- **OpenAPI 3 Spec:** `POST /api/plugins/import-openapi` generates a plugin module automatically from an OpenAPI 3 JSON/YAML spec.
- **Built-in Node:** Add the spec & executor in `flowforge/transforms.py`, `flowforge/integrations.py`, `flowforge/rag.py`, or `flowforge/nodes.py`, register any side-effect operations for Simulate Mode (`simulate=True`), add linter awareness in `flowforge/linter.py` if outbound, and add offline unit + API tests.

---

## 5. Security Rules (Must Hold on Every Change)

1. **Host & Origin Guard:** Every route outside `/webhook/*` checks `Host` against `ALLOWED_LOCAL_HOSTS` (`localhost`, `127.0.0.1`, `::1` only — never add `"testserver"` to production code; inject it only in `tests/test_helpers.py`). Every state-changing request outside `/webhook/*` validates `Origin`.
2. **JSON-Only Bodies:** `/api/*` and `/mcp` `POST`/`PUT`/`PATCH` require `Content-Type: application/json` (`415` otherwise).
3. **MCP Least Privilege:** Refuse all `/mcp` calls when `FLOWFORGE_MCP_TOKEN` is unset; list/run only `mcp_exposed: true` workflows; return only the terminal node's output on `tools/call`.
4. **Webhooks Secure by Default:** Require `webhook_secret` (`X-Webhook-Secret`, `Bearer`, or HMAC-SHA256) unless `"public": true` is explicitly set on the trigger (`cli.py lint` warns on public webhooks).
5. **No Paid APIs or Network in Tests:** All tests must run offline using local mocks, `unittest.mock`, or local stub HTTP servers.

---

## 6. Test & Verification Commands

```powershell
# Full offline unit + E2E + security test suite (must pass on Python 3.11-3.13)
python -m unittest discover -s tests -v

# Static governance lint & tamper-evident audit chain verification
python cli.py lint
python cli.py verify

# Workflow regression eval gate
python cli.py eval wf_webhook_triage --min-score 1.0
```
