# FlowForge

**An open-source (MIT), local-first visual workflow automation engine — built in Python + FastAPI + SQLite with a zero-build drag-and-drop node-graph studio.**

FlowForge gives you n8n-style visual DAG automation completely locally, with MIT licensing, encrypted local secrets, live webhooks, 5-field cron schedules, per-node retries, and zero Docker or Node/npm build steps.

## Key Features
- **Interactive Visual Node Studio (`http://localhost:8600`):** Pan, zoom, auto-fit, **Auto-Layout**, drag nodes, wire cubic-Bezier connections across ports (`main`, `true`/`false`, `route_0`/`route_1`/`fallback`), keyboard shortcuts (`Ctrl+S`, `Ctrl+Enter`, `Delete`), live execution badges (`✓ ms · items · tries`), and a 1-click **Test POST** webhook tester.
- **16 Built-in Nodes:**
  - *Triggers (3):* Manual Trigger, Live HTTP Webhook (`/webhook/{workflow_id}`), Schedule Trigger (5-field Cron via `croniter` or interval)
  - *Actions (6):* HTTP Request (`httpx`), AI / LLM (Gemini & OpenAI-compatible), Notify (Slack / Discord / JSON webhook), SQLite Query (`data/workspace/*.db`), Python Code Transform, Local File I/O
  - *Logic (3):* If Branch (`true`/`false`), Multi-route Switch, Delay
  - *Data (4):* Set Fields, Filter Items, Split Out (explode arrays into items), Merge (append or deduplicate by key)
- **Resilient DAG Execution Engine:** Topological execution with cycle detection, skipped-branch propagation, per-node **retries with exponential backoff**, and full millisecond timing telemetry.
- **n8n-Style Expressions:** `{{ $json.field }}`, `{{ $node["Node Name"].json.field }}`, `{{ $secret.KEY }}`, `{{ $env.VAR }}`, and `{{ $now }}`.
- **Fernet-Encrypted Secrets Vault:** Secrets are encrypted at rest in SQLite using `cryptography.fernet.Fernet` with a local gitignored key (`data/.vault.key`).
- **n8n JSON Importer:** Paste any exported n8n `.json` workflow to convert standard nodes and connections into FlowForge automatically.
- **3 Seeded Starter Workflows:** Live USD/ZAR FX Alert Pipeline, Webhook Invoice Triage Router, and Batch Orders → Split, Filter & SQLite.

## Quickstart

```powershell
git clone https://github.com/sihlangu-mthembu/flowforge.git
cd flowforge
python -m venv .venv
& ".\.venv\Scripts\python.exe" -m pip install -r requirements.txt
& ".\.venv\Scripts\python.exe" server.py
```

Open **`http://localhost:8600`** and click **▶ Run Workflow** (or `Ctrl+Enter`).

## Tests

```powershell
& ".\.venv\Scripts\python.exe" -m unittest discover -s tests -v
```

## License
MIT
