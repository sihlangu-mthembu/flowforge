# FlowForge

**An open-source (MIT), local-first visual workflow automation engine — built in Python + FastAPI + SQLite with a zero-build drag-and-drop node-graph studio.**

FlowForge gives you full n8n-class visual DAG automation completely locally — with parallel wave execution, live Server-Sent Events (SSE) streaming, error output ports, reusable sub-workflows, an autonomous tool-calling AI Agent node, data pinning, a clickable `$json` expression picker, Fernet-encrypted typed credentials (including OAuth2 auto-refresh), a drop-in Python Plugin SDK, headless CLI, and Docker support.

## Highlights

- **Interactive Visual Node Studio (`http://localhost:8600`):**
  - Pan, zoom, auto-fit, **Auto-Layout**, drag nodes, and wire cubic-Bezier connections across `main`, `true`/`false`, `route_0`/`route_1`/`fallback`, and orange-dashed **`error` output ports**.
  - **Live SSE Streaming Execution:** Nodes pulse amber in real time while executing and update step-by-step with millisecond timings, item counts, retry counts, `📌 pinned`, and `⚠ error routed` badges.
  - **Authoring Ergonomics:** **▶ Test Node** single-node execution, **📌 Pin / Unpin Output** to freeze mock data and skip external API calls while iterating, and a clickable **`$json` Expression Picker** in the Inspector.
  - **Keyboard Shortcuts & Live Webhook Tester:** `Ctrl+S` save, `Ctrl+Enter` run, `Delete` remove node, plus a 1-click **Test POST** modal.
- **21 Nodes (19 Built-ins + 2 Drop-in Plugins):**
  - *Triggers (3):* Manual Trigger, Live HTTP Webhook (`/webhook/{id}` with optional `X-Webhook-Secret`, `Bearer`, or HMAC-SHA256 `X-Hub-Signature-256` auth), Schedule Trigger (5-field Cron via `croniter` or fixed interval)
  - *Actions (7):* HTTP Request (`httpx` + typed credentials + retries), AI / LLM (Gemini & OpenAI-compatible + JSON mode), **AI Agent (Tools)** (autonomous ReAct loop with `http_get`, `python_eval`, and `now`), Notify (Slack / Discord / JSON webhook), SQLite Query (`data/workspace/*.db`), Python Code Transform, Local File I/O
  - *Logic (5):* If Branch, Multi-route Switch, Delay, **Execute Sub-Workflow** (with recursion guard), **Loop / Paginate** (`http_pages` & `chunk_batches`)
  - *Data (4):* Set Fields, Filter Items, Split Out, Merge (`append` / `dedupe_by_key`)
  - *Plugins (2 + unlimited custom):* RSS / Atom Feed Reader (`plugins/rss_feed.py`), CSV Parser / Builder (`plugins/csv_parser.py`) — drop any `.py` file into `plugins/` and click `↻` to hot-reload!
- **Parallel DAG Engine:** Topological wave execution (`asyncio.gather`) runs independent branches concurrently, routes failures through wired `error` ports, supports exponential-backoff retries, and persists full execution history with 1-click pruning.
- **Fernet-Encrypted Secrets & Typed Credentials Vault:** Secrets (`{{ $secret.KEY }}`) and typed credential profiles (`bearer`, `basic`, `api_key_header`, `oauth2` with automatic refresh-token rotation) are encrypted at rest in SQLite using `cryptography.fernet.Fernet` and a local gitignored key (`data/.vault.key`).
- **4 Seeded Starter Workflows:**
  1. *Live USD/ZAR FX Alert Pipeline*
  2. *Webhook Invoice Triage Router*
  3. *Batch Orders → Split, Filter & SQLite*
  4. *Parallel + Error Port + Sub-Workflow + Plugin* (runs 100% locally in <50ms)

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
# Run any workflow from the terminal or CI/CD
& ".\.venv\Scripts\python.exe" cli.py list
& ".\.venv\Scripts\python.exe" cli.py run wf_resilient_parallel
& ".\.venv\Scripts\python.exe" cli.py export wf_fx_monitor -o fx.json
& ".\.venv\Scripts\python.exe" cli.py import my_n8n_export.json

# Or launch with Docker Compose
docker compose up -d
```

## Writing a Custom Plugin (`plugins/*.py`)

Drop any `.py` file into `plugins/` exporting `NODE_SPEC` and `async def execute(node, items, ctx)` — then click `↻` in the Studio palette (or `POST /api/plugins/reload`) to load it live with zero server restarts.

## Tests

```powershell
& ".\.venv\Scripts\python.exe" -m unittest discover -s tests -v
```

## License
MIT
