# FlowForge

**An open-source (MIT), local-first visual workflow automation engine — built in Python + FastAPI + SQLite with a zero-build drag-and-drop node-graph studio.**

FlowForge gives you full n8n-class visual DAG automation completely locally — with a real safe expression engine (`simpleeval` + `jmespath`), per-node async future scheduling, a durable SQLite job queue with instant cancellation, custom HTTP responses via `Respond to Webhook`, live SSE streaming, error output ports, reusable sub-workflows, data pinning, Fernet-encrypted credentials (including OAuth2 refresh), a drop-in Python Plugin SDK, headless CLI, and localhost-only security hardening.

## Highlights

- **Security Hardening for Local Single-User Use (S1–S5):**
  - **Host, Origin & Content-Type Guards (S1):** Every non-`/webhook/*` route validates `Host` (`localhost`/`127.0.0.1`/`::1` only — never `testserver`), every state-changing non-webhook request validates `Origin` (`403 Forbidden`), and `/api/*` + `/mcp` `POST`/`PUT`/`PATCH` requests require `Content-Type: application/json` (`415 Unsupported Media Type`) to enforce CORS preflight.
  - **Safe AST Math for AI Agents (S2):** The agent's `python_eval` tool uses a strict Python `ast` arithmetic evaluator (`+ - * / // % **`, `round`, `min`, `max`, `abs`, `sum`), refusing attribute access or sandbox escapes such as `().__class__`.
  - **Isolated Child Process for Python Code (S3):** `code_python` runs in a child subprocess with a configurable timeout (default `30s`) and POSIX memory cap (`resource.setrlimit`), preventing infinite loops from freezing the server. Clearly labelled *"Runs Python with full access to this machine."*
  - **Localhost-Only Docker Port (S4):** `docker-compose.yml` binds `"127.0.0.1:8600:8600"` only.
  - **Safe Webhook Defaults (S5) & Secret Redaction:** Webhooks accept `POST` only by default (`405` on `GET`), require a `webhook_secret` (`X-Webhook-Secret`, `Bearer`, or HMAC-SHA256) unless explicitly marked `"public": true` (which `cli.py lint` warns on), return only `{"execution_id", "status"}` (`202 Accepted`) unless a `Respond to Webhook` node builds a custom reply, and redact stored vault secret values as `***`.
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
- **Durable Wait / Resume, Four-Eyes Approvals & Review Queue (E5 + H):**
  - `Wait / Resume` pauses workflows durably in SQLite (surviving server restarts!) across 4 modes: `duration`, `until_date`, `callback`, and `form`.
  - `Human Approval` supports **Microsoft Entra ID SSO (`GET /auth/entra/login`, `GET /auth/entra/callback`, `GET /api/auth/me`, signed HttpOnly `ff_entra_session`)** with local OS-user fallback explicitly labelled `"local, not four-eyes"`, **Four-Eyes** (`required_approvers: N`, blocking self-approval by the maker/editor and duplicate votes from the same identity), **Edit-Before-Approve** (showing editable fields next to source quotes and recording accuracy corrections in SQLite at `GET /api/review-queue/corrections`), SLA timers, durable **Escalation timers** (`auto_reject` / `notify_escalate`), an auditor `approver_chain` + `distinct_identities` record in every Evidence Pack, and a cross-workflow **Review Queue** dashboard (`GET /review-queue`, `GET /api/review-queue`).
- **Engine v2 Depth (E10–E14):**
  - **Concurrent Batch Loops (`loop_paginate`, E10)** & **Parallel Map (`parallel_map`, E11):** bounded-concurrency ordered batches (tested on 1,000 items in batches of 50 at concurrency 4) and per-item sub-workflow mapping with per-item retries, timeouts, and partial-failure isolation.
  - **Typed Sub-Workflows (E12):** declare `settings.input_schema` / `output_schema` checked on save (`422`) and fed directly into MCP `inputSchema`.
  - **Idempotency Ledger (E13):** optional `idempotency_key` on any side-effect node guarantees exactly-once delivery across retries/replays (`already_sent` skip + Simulate Mode `would_send` / `already_sent`).
  - **Concurrency Keys & Per-Credential Rate Limits (E14):** serialize runs per `settings.concurrency_key` (e.g. `{{ $json.fund }}`) and enforce shared `rate_limit_rps` / `rate_limit_rpd` per credential (queuing rather than failing).
- **Retry from Failed Node & Error Workflow (E6):**
  - `↻ Retry from here` (`POST /api/executions/{id}/retry-from/{node_id}` or `/retry`) reuses saved upstream node outputs and re-executes only from the failed node onward against the current workflow version.
  - Workflows can configure an **Error Workflow** (`⚙` Workflow Settings -> `error_workflow_id`) that automatically fires on failure with the failed node, error, and execution ID.
- **Binary File Pipeline (E7):**
  - Binary files are stored on disk under `data/binary/<execution_id>/` (referenced via `item.binary.data.{file_name, mime_type, size, ref}` and cleaned up automatically when execution history is pruned).
  - Supports multipart file uploads on `/webhook/{id}`, binary HTTP downloads & uploads, **Extract from File** (PDF via `pdfplumber`, XLSX via `openpyxl`, DOCX via `python-docx`, CSV, JSON), **Convert to File** (CSV/XLSX/JSON/text), **Compress / Zip**, and inline preview/download links in the Studio Inspector (`/api/binary/{ref}`).
- **Real Production CLI Tool Bridge, Pipeline Runner & Workbench Adapter (T1 + U1 + Step 1/3):**
  - `Run Tool (Allowlist)` executes ONLY commands declared in `tools.toml` (no shell expansion, restricted `env_allow` environment isolation, per-run temp directory with `{cli:<bin>}`, `{data}`, `{today}`, `config:<name>` workspace/TOML inputs, `csv`/`json`/`md`/`xlsx`/`text`/`file` output parsers + binary attachments, and per-tool `ok`/`warn`/`block` exit-code lists — never assuming 0/1/2 everywhere).
  - Ships **16 real production CLI entries (`real_*`)** pointing directly at the pip-installable CLIs from `github.com/sihlangu-mthembu/<repo>` (`custodian-recon`, `recon-3way`, `unit-price-check`, `fee-verifier`, `reporting-kit`, `pack-check`, `mandate-check`, `pm-docs`, `pm-forecast`, `extractkit`, `intake`, `dq-monitor`, `idx`, `ldi`, `reg-watch`, `pipeline`), while marking the lightweight stand-ins `demo_fixture = true` for offline test fixtures, plus `cli.py tools import-catalog <tools.yaml>`.
  - **`Run Pipeline (Headless Runner)` (`pipeline_run`):** Bridges FlowForge to the headless `pipeline` runner — runs `pipeline run <file> --out summary.md`, parses the Markdown step table, attaches `pipeline_summary.md` as binary, and automatically routes any `WARN` or `BLOCKED` step into the FlowForge Review Queue.
- **Unified AI Model Layer, LiteLLM Fallbacks & Cost Telemetry (A1 + U5 + T3):**
  - Supports **Ollama (free local)**, **LiteLLM / AWS Bedrock (SigV4)**, **Groq**, **Gemini**, **Anthropic**, **OpenAI**, **Azure OpenAI**, and **OpenAI-compatible** gateways, with LiteLLM cost-map pricing + manual override table and per-node `fallback_models` recording the exact `model_used` into SQLite (`impact_log`).
- **Checked Structured Extraction (A2 — Beyond n8n):**
  - `Structured Extract (Checked)` extracts schema fields + verbatim supporting quotes from text or binary PDF/DOCX files, deterministically verifies quote grounding, normalizes currencies (`"R1,250,000.00"` = `1250000`), checks declared arithmetic rules (`subtotal + vat == total`), retries the model once with exact validation feedback on failure, and routes clean items to **`auto`** and flagged items to **`review`**.
- **Workflow Version History & Git Sync (E8):**
  - Every save automatically records a version (`author`, timestamp, diff summary, canonical snapshot) viewable via **📜 Version History** with 1-click **Rollback**.
  - `cli.py export-all ./workflows` writes byte-identical sorted-key JSON files for clean git diffs; `cli.py import-all ./workflows` restores them.
- **Workable Run History & Studio Ergonomics (E9 + Phase 5):**
  - Filter execution history by workflow, status, trigger type, and date; **↻ Replay** any past run with its original trigger payload; automatic 1 MB per-node stored data cap with truncation note; retention pruning by `keep` or `older_than_days`.
  - Inspector output viewer toggles between **JSON**, **Table**, and clickable **Schema** views; canvas includes **Undo/Redo** (`Ctrl+Z`/`Ctrl+Y`), **Copy/Paste/Duplicate** (`Ctrl+C`/`Ctrl+V`/`Ctrl+D`), draggable **Sticky Notes** (`+ Note`), **Quick Node Palette** (`Ctrl+K`), and **item counts on edges**.
- **Guardrails & POPIA Compliance (A6) + MCP Both Ways (A4):**
  - `Guardrails (PII / Policy)` detects & masks South African 13-digit ID numbers (Luhn + `YYMMDD` validated), emails, phone numbers, and bank accounts, blocks prompt injection attempts, enforces blocklists/disclaimers, and routes across **`pass` / `flag` / `block`**.
  - **MCP Server (`POST /mcp`, JSON-RPC 2.0):** Protected by `FLOWFORGE_MCP_TOKEN` Bearer auth (refuses all calls when unset), exposes 10 **MCP authoring tools** (`list_nodes`, `get_node_schema`, `get_workflow`, `create_workflow`, `update_workflow`, `validate_workflow`, `simulate_run`, `get_run` with deterministic narrative, `lint_workflow`, `diff_versions`) plus **only** opted-in `"mcp_exposed": true` workflows (trigger-derived `inputSchema`, terminal-node-only output); every change records a version and an `authoring_audit` entry.
- **AI-Directed Building Foundation (Strict Validation, Schemas, Diffs & `AGENTS.md`):**
  - **Strict `422` Validation on Save & Run:** Rejects unknown node types/fields, wrong types, invalid select enums, bad JSON, unparseable `{{ ... }}` expressions, broken edges/ports, and cycles with `{node_id, field, problem, fix}`. Set `"draft": true` to save incomplete work without allowing execution.
  - **Node JSON Schemas & Live Docs:** `GET /api/nodes/{type}/schema` returns full JSON Schema, expression-capable fields, output port examples, and an example node; `GET /docs/nodes` generates the reference page from the same source.
  - **Version Diff & Deterministic Run Narrative:** Compare any two versions in the Studio (**📜 Versions → Diff Versions**) or via `GET /api/workflows/{id}/diff`, and read zero-AI plain-English run stories via `GET /api/executions/{id}/narrative`. See [AGENTS.md](AGENTS.md) for the complete AI authoring contract.
  - **Fail-Safe Everywhere (U2) & Sample Payload Runs (U4):** Checking tools and guardrails route empty/missing input to `warn`/`flag`/`review` (never `ok`/`pass`), `cli.py lint` includes `unchecked_empty`, manual runs honor trigger `sample_payload`, and `POST /api/workflows/{id}/run` supports `from_execution_id` ("Run with…").
- **Beyond n8n — Governance & Zero Lock-In (Phase 6):**
  - **🧪 Simulate Mode:** Toggle dry-run (`🧪 Sim` or `cli.py run --simulate`) to intercept all side-effect nodes (HTTP POST/PUT/DELETE, email, notify, file/SQL writes, side-effect tools) and inspect exactly what would happen without sending anything.
  - **🔐 Tamper-Evident Audit Hash Chain:** Every persisted execution is SHA-256 hash-chained from `GENESIS`; `cli.py verify` / `GET /api/audit/verify` proves no historical execution or approval was altered.
  - **🔍 Workflow Linter (`cli.py lint` / `GET /api/workflows/{id}/lint`):** Flags hardcoded secrets, pinned demo data in active workflows, unapproved AI external sends, missing error handling, and disallowed HTTP hosts.
  - **🐍 Export to Standalone Python (`cli.py export-python` / `GET /api/workflows/{id}/export-python`):** Generates a clean, zero-FlowForge-dependency `asyncio` Python script runnable in cron, Lambda, or Step Functions.
- **Function-Calling AI Agent with SQLite Memory & Side-Effect Gating (A3):**
  - Native tool/function calling across Ollama, OpenAI, Anthropic, Gemini, and Azure OpenAI (no brittle ReAct text parsing).
  - Supports built-in safe tools (`python_eval`, `http_get`, `now`), **any FlowForge sub-workflow attached as a tool**, and **auto-discovered MCP server tools**.
  - Persistent SQLite conversation memory keyed by `session_id` (configurable window), step + USD cost budgets, and automatic **Human Approval gating** (pause or route to `approval_required`) whenever the agent invokes a tool with `side_effects: true` (or simulated cleanly in Simulate Mode).
- **Local Hybrid RAG + Verified Citations + 30-Q Eval Gate (A5 + U6):**
  - `RAG Document Chunker` (heading-aware + PDF page tracking), `RAG Vector Store Index` (auto-selects `sentence-transformers` `BAAI/bge-small-en-v1.5` when installed and attaches an explicit `embedding_warning` when falling back to zero-dependency `local_hash`), `RAG Hybrid Retriever` (BM25 + dense vector cosine fusion), and `RAG Answer (Cited + Checked)` verifying every `[cite:chunk_id]` and quote in code. Includes a 30-question retrieval quality benchmark (`recall@5` + citation pass rate) gated in CI.
- **Email In / Out & Enterprise Connectors (U3 + B3):**
  - Inbound **`IMAP Email Trigger`** (seen-UID SQLite state, sender/subject/attachment filters, binary attachments, mark-read/move) and **`Microsoft Graph Mail Trigger (Delta)`** (`@odata.deltaLink` persistence + binary attachments).
  - Outbound `Send Email (SMTP)` supports `send`/`reply`/`forward` modes preserving `In-Reply-To`/`References` threading headers and building HTML from Markdown.
  - **Databricks & Microsoft 365 Enterprise Platforms (Step 4):**
    - **`Databricks SQL` (`databricks_sql`):** Queries governed Databricks SQL Warehouses via `databricks-sql-connector` using vault-encrypted PAT tokens (`read_only=True` by default, blocking DDL/DML writes; includes an offline SQLite mock for CI/tests).
    - **Microsoft 365 (`ms_graph`):** Ready-made actions for `sharepoint_watch_folder`, `sharepoint_download_file`, `sharepoint_upload_file`, `teams_post`, `outlook_shared_mailbox_list`, `outlook_send`, and `excel_read`/`excel_append`.
    - **Export to Databricks Notebook Job (`cli.py export-databricks` / `GET /api/workflows/{id}/export-databricks`):** Exports any approved workflow into a runnable `# Databricks notebook source` Python job preserving step order and `dbutils.secrets.get(...)` secret references so FlowForge can design and prove flows before running on sanctioned Databricks infrastructure.
- **OpenAPI 3 Auto-Node Generator (B1), 65+ Node n8n Importer (B5), Workflow Evals (A7) & NL Drafter (A8):**
  - `POST /api/plugins/import-openapi`: turns any OpenAPI 3 spec (URL or JSON) into working FlowForge plugin nodes with auth scheme hints & parameter fields.
  - `POST /api/workflows/import-n8n`: maps **65+ common n8n node types**, converts common `$('Node').item.json` / `$json['k']` expressions, and returns a structured `import_report`.
  - **Workflow Evals (`cli.py eval <id> --min-score 1.0` / `POST /api/workflows/{id}/eval`):** save trigger payloads + field assertions (`equals`, `approx`, `contains`, `exists`) per workflow and gate changes in CI with versioned score history.
  - **✨ Describe-It Draft Generator (`POST /api/workflows/draft` + `✨ Draft` button):** generates an auto-laid-out, schema-validated unsaved draft graph from plain English.
- **Regulated Finance Core (Beyond n8n — Part 4):**
  - **Business-Calendar Scheduling (`calendar_sa.py`):** South African public holidays (incl. Sunday→Monday observance) + firm closures supporting `"business day 3 of each month"`, `"last business day of the quarter"`, and `"T+2"` with next-12-dates preview (`GET /api/schedule/preview`).
  - **Reconciliation Node (`reconcile_datasets`):** Key matching with per-column abs/rel tolerances (`matched` / `breaks` / `unmatched_a` / `unmatched_b` / `escalated`), persisting break ageing in SQLite across runs and escalating breaks older than N days.
  - **Number-Check Node (`number_check`):** Traces every quantitative figure in text (e.g., AI commentary) against a source table within tolerance, routing clean commentary to `auto` and unmatched figures to `review`.
  - **Auditor Evidence Pack Zip (`GET /api/executions/{id}/evidence-pack`):** One self-contained `.zip` containing `manifest.json` (SHA-256 checksums), `inputs_outputs.json`, `node_results.json`, `approvals.json`, `audit_chain_verification.json`, `workflow_version.json`, and `run_narrative.txt`.
  - **Policy-as-Code (`policies.toml`):** Enforced on save & run (`422` on violation) for plaintext secrets, unapproved AI outbound sends, guardrails-before-LLM, host allowlists, and public webhook justification — unless an active time-bound exception (`expires_at`) is recorded.
- **Hosted Triggers, Data Validation Gate, Public Finance Data & Operations (T / D / C3 / O):**
  - **Hosted Form Trigger (`/forms/{id}`) & Chat Trigger (`/chat/{id}` + `/api/chat/{id}`):** Local dark-amber form UI (text, number, date, dropdown, multipart file upload) and session-memory chat UI, both behind the `Host`/`Origin` guard.
  - **SQL New-Rows Watermark Trigger (`sql_poll_trigger`):** Persists monotonic watermarks in SQLite `poll_state` so only newly inserted/updated rows trigger runs.
  - **Data Validation Gate (`validate_data`):** Deterministic per-column schema validation (`type`, `required`, `min`, `max`, `regex`, `unique`) routing clean rows to `valid` and failures with per-row reasons to `invalid` (failing safe on empty input).
  - **Public Finance Data (`public_finance_data`):** Reference rates & macro indicators from SARB, ECB, World Bank, and FRED stamping `data_source`, `series`, and `retrieved_at` on every item.
  - **Operations Metrics, Control Register, Opportunity Tracker CSV & Safe Backup/Restore:** `GET /metrics` & `GET /api/metrics` (p50/p95 latency, runs, failures, hours saved, AI cost, control tags), `GET /api/metrics/opportunity-tracker.csv`, plus `cli.py backup <out>` (excludes `.vault.key` by default; pass `--include-key` for a passphrase-encrypted scrypt+Fernet full backup; SHA-256 manifest acts as a corruption check) & `cli.py restore <archive>` (refuses to overwrite existing data without `--force` and keeps a `pre_restore_<timestamp>` copy before overwriting).
- **Backfills, Environments, Templates, Analytical SQL/Docs & Model Governance (E15–E17 / D / Part 4):**
  - **Backfills (`POST /api/workflows/{id}/backfill`, E15):** Run any workflow over a date range (`daily`, `business_days` skipping SA public holidays, or `monthly`), sequential or parallel, with `$now` and `$today` pinned to each period.
  - **Environments & `$vars` (`GET/PUT/DELETE /api/vars`, E16):** Maintain separate `dev` / `prod` variable sets accessible anywhere via `{{ $vars.key }}`.
  - **Parameterized Templates (`GET/POST /api/templates`, `POST /api/templates/{id}/instantiate`, E17):** Save reusable workflows with `{{param.name}}` placeholders and instantiate validated workflows with custom values.
  - **SQL Analytics (`sql_analytics`), Excel Template (`excel_template`) & Word Template (`doc_template`):** Run read-only DuckDB (locked with `enable_external_access=False` and `lock_configuration=True` so file/URL functions are refused) or SQLite analytical SQL (GROUP BY, window functions, CTEs) over items; fill `.xlsx` templates preserving formatting and formulas (or read multi-sheet/named-range workbooks); fill `.docx` templates across paragraphs & tables.
  - **Model Governance (Part 4):** **Prompt Registry** (`GET/POST /api/prompts`, `POST /api/prompts/{id}/publish`) saving unevaluated prompts as `draft` by default and gating promotion to `active` on workflow eval scores (`422` if below `min_score`), per-workflow **`settings.max_cost_usd`** cost budget enforcement (checked both inside the agent loop after each LLM call and across nodes) + `model_card` stamping, and **Agent Explain-and-Check Plan Review** storing HMAC-signed, single-use, expiring server-side plan approvals from `/approve/{ex_id}/{token}` (never trusted from trigger/item payloads) and blocking execution on any drift.
- **71 Nodes (69 Built-ins + 2 Drop-in Plugins):**
  - *Triggers (9):* Manual Trigger, Live HTTP Webhook, Schedule Trigger (Cron + SA Business Calendar), Form Trigger (Hosted UI), Chat Trigger (Hosted UI), SQL New-Rows Trigger (Watermark), Folder Watcher, IMAP Email Trigger, Microsoft Graph Mail Trigger (Delta)
  - *Actions (23):* HTTP Request, AI / LLM, AI Agent (Tools + Memory + Plan Review), Structured Extract (Checked), RAG Document Chunker, RAG Vector Store Index, RAG Hybrid Retriever, RAG Answer (Cited + Checked), Respond to Webhook, Notify, Send Email (SMTP), Microsoft Graph (M365 — SharePoint Watch/Read/Write, Teams, Outlook Shared Mailbox, Excel), Google Workspace (Gmail/Drive/Sheets), SFTP / FTP File Transfer, Public Finance Data (SARB/ECB/WB/FRED), **Databricks SQL (Read-Only Guard)**, Database Query (Read-Only Guard), SQLite Query, Python Code (subprocess), Read / Write File, Run Tool (Allowlist), **Run Pipeline (Headless Runner)**, MCP Client
  - *Logic (12):* If Branch, Switch, Execute Sub-Workflow, Parallel Map (Sub-Workflow), Loop / Paginate (Concurrent Batches), Delay, Wait / Resume, Human Approval (Entra ID SSO + Four-Eyes), Guardrails (PII / Policy), **Number-Check (Commentary vs Table)**, No Operation, Stop and Error
  - *Data (25):* Set Fields, Filter Items, Split Out, Merge, Extract from File, Convert to File, Compress / Zip, Aggregate, Summarize, Sort, Limit, Remove Duplicates, Rename Keys, Compare Datasets, **Reconcile Datasets (Tolerances + Ageing)**, **Data Validation Gate**, **SQL Analytics (DuckDB / In-Memory)**, **Excel Template (Read / Fill Preserving Formulas)**, **Word Document Template (.docx)**, Date & Time, Crypto / Hash, HTML Extract, XML ↔ JSON, Markdown ↔ HTML, Edit Image (Pillow)
  - *Plugins (2 + unlimited custom):* RSS / Atom Feed Reader, CSV Parse / Build
- **18 Seeded Workflows + 6 Ready-Made RisCura Production Templates** — including **5 Flagship Regulated-Finance Workflows (Part 5)** runnable 100% offline plus **6 Template Gallery blueprints** wired to the real CLIs (*Month-End Client Pack*, *Manager Fee Invoices*, *Daily Custodian Reconciliation*, *Capital Calls*, *Index Publication*, and *Daily Regulatory & Issuer Watch*).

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
& ".\.venv\Scripts\python.exe" cli.py run wf_resilient_parallel --simulate
& ".\.venv\Scripts\python.exe" cli.py lint
& ".\.venv\Scripts\python.exe" cli.py verify
& ".\.venv\Scripts\python.exe" cli.py eval wf_webhook_triage --min-score 1.0
& ".\.venv\Scripts\python.exe" cli.py export-python wf_fx_monitor -o fx_standalone.py
& ".\.venv\Scripts\python.exe" cli.py export-databricks wf_fx_monitor -o fx_databricks_job.py
& ".\.venv\Scripts\python.exe" cli.py export-all ./workflows
& ".\.venv\Scripts\python.exe" cli.py import-all ./workflows
& ".\.venv\Scripts\python.exe" cli.py import my_n8n_export.json
& ".\.venv\Scripts\python.exe" cli.py backup ./flowforge-backup.zip
& ".\.venv\Scripts\python.exe" cli.py restore ./flowforge-backup.zip --data-dir ./data_restored

# Or launch locally via Docker (bound to 127.0.0.1:8600 only)
docker compose up -d
```

## Tests

```powershell
& ".\.venv\Scripts\python.exe" -m unittest discover -s tests -v
```

## Limits, Stated

- **Single-user local tool (optional Entra ID SSO for approvals):** Studio UI has no multi-tenant RBAC; `Host`/`Origin` guards protect the local API, while **Microsoft Entra ID OIDC SSO** (`FLOWFORGE_ENTRA_TENANT_ID`, `FLOWFORGE_ENTRA_CLIENT_ID`, `FLOWFORGE_ENTRA_CLIENT_SECRET`) authenticates distinct approvers for real four-eyes sign-off (falling back to the local OS user explicitly labelled `"local, not four-eyes"`).
- **Python Code node trust boundary:** Runs Python in a child process with timeout (and POSIX `RLIMIT_AS` memory cap; Windows enforces timeout only) with **full access to the local machine**. Only run code you trust.
- **Optional heavyweight extras not bundled by default:** Installing `sentence-transformers` enables neural `BAAI/bge-small-en-v1.5` embeddings for RAG (defaults to zero-dependency `local_hash` + BM25 hybrid or Ollama embeddings); installing `paramiko` enables SSH SFTP transport (`ftp`/`ftps`/`local_mirror` work out of the box); installing `databricks-sql-connector` enables live Databricks SQL Warehouse queries.
- **GitHub Actions CI:** Automated Python 3.11–3.13 matrix runs the full 130-test offline suite (including locked-down DuckDB tests, signed agent plan approvals, Entra ID four-eyes identity enforcement, `pipeline_run`, `databricks_sql`, Databricks job export, all 6 RisCura templates, encrypted backups, prompt eval gates, the 30-question retrieval eval gate, and all 5 flagship golden runs — with the live private-CLI golden test auto-running locally whenever the private `sihlangu-mthembu/*` CLIs are installed), `cli.py lint`, and `cli.py verify` on every push and PR via `.github/workflows/ci.yml`.
- **Secrets key location:** Fernet encryption key is stored locally in gitignored `data/.vault.key` (suitable for single-laptop use; move to a KMS before any shared deployment).

## License
MIT
