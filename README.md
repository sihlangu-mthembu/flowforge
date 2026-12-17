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
- **Durable Wait / Resume & Human Approval (E5):**
  - `Wait / Resume` pauses workflows durably in SQLite (surviving server restarts!) across 4 modes: `duration`, `until_date`, `callback` (`/resume/{execution_id}/{token}`), and `form` (hosted local HTML form).
  - `Human Approval` creates a one-time Approve / Reject page (`/approve/{execution_id}/{token}`) with approver name and comment, routing items down the `approved` or `rejected` port on resume.
- **Retry from Failed Node & Error Workflow (E6):**
  - `↻ Retry from here` (`POST /api/executions/{id}/retry-from/{node_id}` or `/retry`) reuses saved upstream node outputs and re-executes only from the failed node onward against the current workflow version.
  - Workflows can configure an **Error Workflow** (`⚙` Workflow Settings -> `error_workflow_id`) that automatically fires on failure with the failed node, error, and execution ID.
- **Binary File Pipeline (E7):**
  - Binary files are stored on disk under `data/binary/<execution_id>/` (referenced via `item.binary.data.{file_name, mime_type, size, ref}` and cleaned up automatically when execution history is pruned).
  - Supports multipart file uploads on `/webhook/{id}`, binary HTTP downloads & uploads, **Extract from File** (PDF via `pdfplumber`, XLSX via `openpyxl`, DOCX via `python-docx`, CSV, JSON), **Convert to File** (CSV/XLSX/JSON/text), **Compress / Zip**, and inline preview/download links in the Studio Inspector (`/api/binary/{ref}`).
- **Allowlisted CLI Tool Bridge (T1):**
  - `Run Tool (Allowlist)` executes ONLY commands declared in `tools.toml` (no shell expansion, no arbitrary free-text commands) and routes items by the exit-code governance contract: **`0 -> ok`**, **`1 -> warn`**, **`2 -> blocked`**, other/timeout -> `error`.
- **Unified AI Model Layer & Impact/Cost Telemetry (A1 + T3):**
  - One provider dropdown across **Ollama (free local)**, **Gemini**, **Anthropic**, **OpenAI**, **Azure OpenAI**, and **OpenAI-compatible** gateways, recording tokens, USD cost, and latency per call into SQLite (`impact_log`) and the **Impact** dashboard modal (`GET /api/impact`).
- **Checked Structured Extraction (A2 — Beyond n8n):**
  - `Structured Extract (Checked)` extracts schema fields + verbatim supporting quotes from text or binary PDF/DOCX files, deterministically verifies quote grounding, normalizes currencies (`"R1,250,000.00"` = `1250000`), checks declared arithmetic rules (`subtotal + vat == total`), retries the model once with exact validation feedback on failure, and routes clean items to **`auto`** and flagged items to **`review`**.
- **Workflow Version History & Git Sync (E8):**
  - Every save automatically records a version (`author`, timestamp, diff summary, canonical snapshot) viewable via **📜 Version History** with 1-click **Rollback**.
  - `cli.py export-all ./workflows` writes byte-identical sorted-key JSON files for clean git diffs; `cli.py import-all ./workflows` restores them.
- **Workable Run History & Studio Ergonomics (E9 + Phase 5):**
  - Filter execution history by workflow, status, trigger type, and date; **↻ Replay** any past run with its original trigger payload; automatic 1 MB per-node stored data cap with truncation note; retention pruning by `keep` or `older_than_days`.
  - Inspector output viewer toggles between **JSON**, **Table**, and clickable **Schema** views; canvas includes **Undo/Redo** (`Ctrl+Z`/`Ctrl+Y`), **Copy/Paste/Duplicate** (`Ctrl+C`/`Ctrl+V`/`Ctrl+D`), draggable **Sticky Notes** (`+ Note`), **Quick Node Palette** (`Ctrl+K`), and **item counts on edges**.
- **46 Nodes (44 Built-ins + 2 Drop-in Plugins):**
  - *Triggers (3):* Manual Trigger, Live HTTP Webhook (POST-only default, multipart file upload, HMAC/Bearer/Secret auth), Schedule Trigger (5-field Cron or interval)
  - *Actions (12):* HTTP Request (JSON & binary download/upload), AI / LLM (6 providers + cost telemetry), AI Agent (Tools), Structured Extract (Checked), Respond to Webhook, Notify (Slack/Discord), **Send Email (SMTP)**, **Database Query (Read-Only Guard)**, SQLite Query, Python Code (subprocess), Read / Write File (JSON/text/binary), Run Tool (Allowlist)
  - *Logic (9):* If Branch, Switch, Execute Sub-Workflow, Loop / Paginate, Delay, Wait / Resume, Human Approval, **No Operation**, **Stop and Error**
  - *Data (20):* Set Fields, Filter Items, Split Out, Merge, Extract from File, Convert to File, Compress / Zip, **Aggregate**, **Summarize**, **Sort**, **Limit**, **Remove Duplicates**, **Rename Keys**, **Compare Datasets**, **Date & Time**, **Crypto / Hash**, **HTML Extract**, **XML ↔ JSON**, **Markdown ↔ HTML**, **Edit Image (Pillow)**
  - *Plugins (2 + unlimited custom):* RSS / Atom Feed Reader, CSV Parse / Build (hot-reload via `↻`)
- **Credentials Vault with Test & OAuth2 PKCE (B4):**
  - Fernet-encrypted `bearer`, `basic`, `api_key_header`, `oauth2` (full Authorization Code + PKCE `S256` at `/oauth/start/{id}` -> `/oauth/callback` + auto-refresh), and `smtp`, with a 1-click **Test** button (`POST /api/credentials/{id}/test`).
- **11 Seeded Starter Workflows:**
  1. *Live USD/ZAR FX Alert Pipeline*
  2. *Webhook Invoice Triage Router*
  3. *Batch Orders → Split, Filter & SQLite*
  4. *Parallel + Error Port + Sub-Workflow + Plugin*
  5. *Quote API — Expressions & Custom 201 Reply (E1/E4)*
  6. *Four-Eyes Payment Approval (E5)*
  7. *Error Alert Handler (E6)*
  8. *PDF Upload → Extract Text & Export CSV (E7)*
  9. *Governance: Data Quality → Mandate Check (T1)*
  10. *Checked Invoice Extract → Auto vs Review (A2/E5)*
  11. *Reconcile & Summarize Datasets (B2)*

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
& ".\.venv\Scripts\python.exe" cli.py export-all ./workflows
& ".\.venv\Scripts\python.exe" cli.py import-all ./workflows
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
- **Not yet implemented (next roadmap milestones):** Microsoft Graph / Google / SFTP / S3 integrations (`B3` remaining), OpenAPI node generator (`B1`), MCP client/server (`A4`), RAG & Guardrails (`A5–A6`), Workflow Evals & NL Draft Generator (`A7–A8`), and Phase 6 (Typed contracts, Simulate mode, hash-chained audit trail, linter, Export to Python).
- **Secrets key location:** Fernet encryption key is stored locally in gitignored `data/.vault.key` (suitable for single-laptop use; move to a KMS before any shared deployment).

## License
MIT
