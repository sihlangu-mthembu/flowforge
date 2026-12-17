# FlowForge

**An open-source (MIT), local-first visual workflow automation engine — built in Python + FastAPI + SQLite with a zero-build drag-and-drop node-graph studio.**

FlowForge gives you full n8n-class visual DAG automation completely locally — with a real safe expression engine (`simpleeval` + `jmespath`), per-node async future scheduling, a durable SQLite job queue with instant cancellation, custom HTTP responses via `Respond to Webhook`, live SSE streaming, error output ports, reusable sub-workflows, data pinning, Fernet-encrypted credentials (including OAuth2 refresh), a drop-in Python Plugin SDK, headless CLI, and localhost-only security hardening.

## Highlights

- **Security Hardening for Local Single-User Use (S1–S5):**
  - **Host & Origin Guard (S1):** `/api/*` rejects non-local `Host` headers and cross-site state-changing `Origin` headers (`403 Forbidden`), blocking browser-based CSRF and DNS-rebinding attacks against `localhost:8600`.
  - **Safe AST Math for AI Agents (S2):** The agent's `python_eval` tool uses a strict Python `ast` arithmetic evaluator (`+ - * / // % **`, `round`, `min`, `max`, `abs`, `sum`), refusing attribute access or sandbox escapes such as `().__class__`.
  - **Isolated Child Process for Python Code (S3):** `code_python` runs in a child subprocess with a configurable timeout (default `30s`) and POSIX memory cap (`resource.setrlimit`), preventing infinite loops from freezing the server. Clearly labelled *"Runs Python with full access to this machine."*
  - **Localhost-Only Docker Port (S4):** `docker-compose.yml` binds `"127.0.0.1:8600:8600"` only.
  - **Safe Webhook Defaults (S5) & Secret Redaction:** Webhooks accept `POST` only by default (`405` on `GET` unless explicitly enabled), return only `{"execution_id", "status"}` (`202 Accepted`) unless a `Respond to Webhook` node builds a custom reply, and stored execution records redact vault secret values as `***`.
- **Real Safe Expression Language (E1):**
  - Arithmetic (`{{ $json.amount * 1.15 }}`), JS ternary (`{{ $json.total > 1000 ? 'big' : 'small' }}`) and Python conditionals, missing paths return `None` without crashing, and errors name both field and expression.
  - Context: `$json`, `$input.all()`, `$input.first()`, `$node["X"].all() / .first() / .item / .json`, `$now`, `$today`, `$workflow.id/.name`, `$execution.id`, `$runIndex`, `$secret`, `$env`.
  - Helpers: `$date(...).plus(days=3).format('YYYY-MM-DD')`, `$jmespath(obj, 'path')`, `len`, `upper`, `lower`, `round`, `sum`, `sorted`, `unique`, `get(obj, path, default)`, `coalesce`.
  - **Live Inspector Preview:** Any Inspector field with `{{ ... }}` shows a real-time evaluated preview for the selected item via `POST /api/expressions/eval`.
- **Per-Node Async Scheduling & Settings (E2):**
  - Each node awaits only its own parents' futures under a global `asyncio.Semaphore` (default `8`), so a slow branch never blocks unrelated branches.
  - Per-node execution settings: `run_mode` (`all_items` / `each_item`), `execute_once`, `continue_on_fail`, `always_output_data`, `timeout_s`, and `retries`.
- **Durable SQLite Job Queue & Stop Control (E3) + Respond to Webhook (E4):**
  - Background queue dispatches runs from SQLite `jobs` with per-workflow concurrency limits (`settings.max_concurrency`), run timeouts, startup `interrupted` recovery, and instant cancellation (`■ Stop` / `POST /api/executions/{id}/cancel`).
  - `Respond to Webhook` sets custom HTTP status codes, headers, and JSON/text bodies from anywhere in a workflow.
- **22 Nodes (20 Built-ins + 2 Drop-in Plugins):**
  - *Triggers (3):* Manual Trigger, Live HTTP Webhook (POST-only default + HMAC/Bearer/Secret auth), Schedule Trigger (5-field Cron or interval)
  - *Actions (8):* HTTP Request, AI / LLM, AI Agent (Tools), **Respond to Webhook**, Notify (Slack/Discord), SQLite Query, Python Code (subprocess), Local File I/O
  - *Logic (5):* If Branch, Switch, Execute Sub-Workflow, Loop / Paginate, Delay
  - *Data (4):* Set Fields, Filter Items, Split Out, Merge
  - *Plugins (2 + unlimited custom):* RSS / Atom Feed Reader, CSV Parse / Build (hot-reload via `↻`)
- **5 Seeded Starter Workflows:**
  1. *Live USD/ZAR FX Alert Pipeline*
  2. *Webhook Invoice Triage Router*
  3. *Batch Orders → Split, Filter & SQLite*
  4. *Parallel + Error Port + Sub-Workflow + Plugin*
  5. *Quote API — Expressions & Custom 201 Reply (E1/E4)*

## Quickstart (Local Python)

```powershell
git clone https://github.com/sihlangu-mthembu/flowforge.git
cd flowforge
python -m venv .venv
& ".\.venv\Scripts\python.exe" -m pip install -r requirements.txt
& ".\.venv\Scripts\python.exe" server.py
```

Open **`http://localhost:8600`** and click **▶ Run** (or `Ctrl+Enter`).

## Headless CLI & Docker

```powershell
& ".\.venv\Scripts\python.exe" cli.py list
& ".\.venv\Scripts\python.exe" cli.py run wf_resilient_parallel
& ".\.venv\Scripts\python.exe" cli.py export wf_fx_monitor -o fx.json
& ".\.venv\Scripts\python.exe" cli.py import my_n8n_export.json

# Or launch locally via Docker (bound to 127.0.0.1:8600 only)
docker compose up -d
```

## Tests

```powershell
& ".\.venv\Scripts\python.exe" -m unittest discover -s tests -v
```

## Limits, Stated

- **Single-user local tool:** No user sign-in, RBAC, SSO, or multi-tenant isolation yet (intentional for local single-machine use; Host/Origin guards protect the local API).
- **Python Code node trust boundary:** Runs Python in a child process with timeout (and POSIX `RLIMIT_AS` memory cap; Windows enforces timeout only) with **full access to the local machine**. Only run code you trust.
- **Not yet implemented (next roadmap milestones):** Wait & Resume / Human Approval (`E5`), Retry from Failed Node & Error Workflow (`E6`), Binary file attachments (`E7`), Workflow version history & git export-all (`E8`), Run Tool allowlist bridge (`T1`), LiteLLM & checked extraction (`A1–A2`), MCP client/server (`A4`), and editor undo/redo/sticky notes (Phase 5).
- **Secrets key location:** Fernet encryption key is stored locally in gitignored `data/.vault.key` (suitable for single-laptop use; move to a KMS before any shared deployment).

## License
MIT
