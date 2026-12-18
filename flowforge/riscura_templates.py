"""Step 5: Six Ready-Made RisCura Workflows (Templates built on real CLIs, M365 & Four-Eyes Approvals)."""

from __future__ import annotations

from typing import Any


RISCURA_TEMPLATES: list[dict[str, Any]] = [
    {
        "id": "tpl_riscura_month_end_pack",
        "name": "RisCura 1: Month-End Client Pack (Real Tools)",
        "description": "feed-intake -> data-quality-monitor -> unit-price-check -> reporting-kit -> pack-check -> Review Queue -> SharePoint release.",
        "parameters": [
            {"name": "settings_file", "label": "reporting-kit settings.toml", "default": "settings.toml"},
            {"name": "sharepoint_folder", "label": "SharePoint Release Folder", "default": "ClientPacks/Published"},
            {"name": "provider", "label": "Feed Provider", "default": "CustodianA"},
        ],
        "workflow": {
            "name": "Month-End Client Pack ({{param.provider}})",
            "description": "Real-tool month-end client pack with pre-publish quality checks, figure tracing, human review, and SharePoint release.",
            "settings": {
                "minutes_saved_per_run": 90,
                "controls": ["completeness-check", "unit-price-check", "figure-tracing", "four-eyes", "evidence-pack"],
            },
            "nodes": [
                {
                    "id": "me1",
                    "type": "schedule_trigger",
                    "name": "Business Day 3 Schedule",
                    "x": 40,
                    "y": 190,
                    "config": {"business_calendar": "business day 3 of each month"},
                },
                {
                    "id": "me2",
                    "type": "run_tool",
                    "name": "Holdings Feed Intake",
                    "x": 280,
                    "y": 190,
                    "config": {"tool_name": "real_feed_intake"},
                },
                {
                    "id": "me3",
                    "type": "run_tool",
                    "name": "Data Quality Monitor",
                    "x": 520,
                    "y": 190,
                    "config": {"tool_name": "real_data_quality_monitor"},
                },
                {
                    "id": "me4",
                    "type": "run_tool",
                    "name": "Unit Price Check",
                    "x": 760,
                    "y": 190,
                    "config": {"tool_name": "real_unit_price_check"},
                },
                {
                    "id": "me5",
                    "type": "run_tool",
                    "name": "Reporting-Kit Pack Builder",
                    "x": 1000,
                    "y": 190,
                    "config": {"tool_name": "real_reporting_kit"},
                },
                {
                    "id": "me6",
                    "type": "run_tool",
                    "name": "Pack-Check Snapshot Gate",
                    "x": 1240,
                    "y": 190,
                    "config": {"tool_name": "real_pack_check"},
                },
                {
                    "id": "me7",
                    "type": "human_approval",
                    "name": "Client Pack Review & Sign-Off",
                    "x": 1480,
                    "y": 190,
                    "config": {
                        "title": "Approve Month-End Client Pack",
                        "summary": "Review reporting-kit & pack-check output before SharePoint release.",
                        "approver_hint": "Head of Client Service",
                        "required_approvers": 2,
                    },
                },
                {
                    "id": "me8",
                    "type": "ms_graph",
                    "name": "Release to SharePoint",
                    "x": 1730,
                    "y": 130,
                    "config": {
                        "operation": "sharepoint_upload_file",
                        "drive_path": "{{param.sharepoint_folder}}/client_pack.docx",
                        "binary_property": "data",
                    },
                },
            ],
            "edges": [
                {"id": "e1", "source": "me1", "sourceHandle": "main", "target": "me2"},
                {"id": "e2", "source": "me2", "sourceHandle": "ok", "target": "me3"},
                {"id": "e3", "source": "me3", "sourceHandle": "ok", "target": "me4"},
                {"id": "e4", "source": "me4", "sourceHandle": "ok", "target": "me5"},
                {"id": "e5", "source": "me5", "sourceHandle": "ok", "target": "me6"},
                {"id": "e6", "source": "me5", "sourceHandle": "warn", "target": "me7"},
                {"id": "e7", "source": "me6", "sourceHandle": "ok", "target": "me7"},
                {"id": "e8", "source": "me6", "sourceHandle": "warn", "target": "me7"},
                {"id": "e9", "source": "me7", "sourceHandle": "approved", "target": "me8"},
            ],
        },
    },
    {
        "id": "tpl_riscura_manager_fees",
        "name": "RisCura 2: Manager Fee Invoices (Real Tools)",
        "description": "Shared Outlook mailbox -> extractkit -> fee-verifier (tiered scales & VAT) -> Four-Eyes Approval -> Payments list.",
        "parameters": [
            {"name": "shared_mailbox", "label": "Shared Mailbox Address", "default": "fees@riscura.example.com"},
            {"name": "payments_file", "label": "Payments Queue Output", "default": "approved_fee_payments.json"},
        ],
        "workflow": {
            "name": "Manager Fee Invoices ({{param.shared_mailbox}})",
            "description": "Reads manager invoices from shared mailbox, extracts grounded figures with extractkit, verifies fee scales with fee-verifier, enforces four-eyes approval.",
            "settings": {
                "minutes_saved_per_run": 45,
                "controls": ["grounded-extraction", "fee-verification", "four-eyes", "evidence-pack"],
            },
            "nodes": [
                {
                    "id": "mf1",
                    "type": "ms_graph",
                    "name": "Read Shared Fees Mailbox",
                    "x": 50,
                    "y": 190,
                    "config": {
                        "operation": "outlook_shared_mailbox_list",
                        "shared_mailbox": "{{param.shared_mailbox}}",
                    },
                },
                {
                    "id": "mf2",
                    "type": "run_tool",
                    "name": "ExtractKit Grounded Reader",
                    "x": 320,
                    "y": 190,
                    "config": {"tool_name": "real_extractkit"},
                },
                {
                    "id": "mf3",
                    "type": "run_tool",
                    "name": "Fee-Verifier Mandate Check",
                    "x": 590,
                    "y": 190,
                    "config": {"tool_name": "real_fee_verifier"},
                },
                {
                    "id": "mf4",
                    "type": "human_approval",
                    "name": "Four-Eyes Fee Approval",
                    "x": 870,
                    "y": 190,
                    "config": {
                        "title": "Four-Eyes Manager Fee Approval",
                        "summary": "Review fee-verifier variance breakdown and approve for payment.",
                        "approver_hint": "Head of Operations & Risk",
                        "required_approvers": 2,
                    },
                },
                {
                    "id": "mf5",
                    "type": "file_io",
                    "name": "Write Approved Payments List",
                    "x": 1160,
                    "y": 130,
                    "config": {"operation": "write_json", "filename": "{{param.payments_file}}"},
                },
            ],
            "edges": [
                {"id": "e1", "source": "mf1", "sourceHandle": "main", "target": "mf2"},
                {"id": "e2", "source": "mf2", "sourceHandle": "ok", "target": "mf3"},
                {"id": "e3", "source": "mf2", "sourceHandle": "blocked", "target": "mf4"},
                {"id": "e4", "source": "mf3", "sourceHandle": "ok", "target": "mf4"},
                {"id": "e5", "source": "mf3", "sourceHandle": "warn", "target": "mf4"},
                {"id": "e6", "source": "mf3", "sourceHandle": "blocked", "target": "mf4"},
                {"id": "e7", "source": "mf4", "sourceHandle": "approved", "target": "mf5"},
            ],
        },
    },
    {
        "id": "tpl_riscura_daily_custodian_recon",
        "name": "RisCura 3: Daily Custodian Reconciliation (Three-Way)",
        "description": "SharePoint custodian folder watch -> recon-3way / custodian-recon -> aged breaks > N days -> Teams alert.",
        "parameters": [
            {"name": "sharepoint_folder", "label": "Custodian Drop Folder", "default": "CustodianFeeds/Daily"},
            {"name": "team_id", "label": "Operations Teams ID", "default": "ops-team"},
            {"name": "channel_id", "label": "Reconciliation Channel ID", "default": "recon-alerts"},
        ],
        "workflow": {
            "name": "Daily Custodian Reconciliation",
            "description": "Watches SharePoint custodian drop folder, runs three-way reconciliation, and escalates aged breaks to Teams.",
            "settings": {
                "minutes_saved_per_run": 50,
                "controls": ["three-way-reconciliation", "break-ageing", "escalation-sla"],
            },
            "nodes": [
                {
                    "id": "cr1",
                    "type": "ms_graph",
                    "name": "Watch SharePoint Custodian Folder",
                    "x": 50,
                    "y": 190,
                    "config": {
                        "operation": "sharepoint_watch_folder",
                        "drive_path": "{{param.sharepoint_folder}}",
                    },
                },
                {
                    "id": "cr2",
                    "type": "run_tool",
                    "name": "Custodian Recon (3-Way)",
                    "x": 340,
                    "y": 190,
                    "config": {"tool_name": "real_recon_3way"},
                },
                {
                    "id": "cr3",
                    "type": "ms_graph",
                    "name": "Post Aged Breaks to Teams",
                    "x": 640,
                    "y": 240,
                    "config": {
                        "operation": "teams_post_message",
                        "team_id": "{{param.team_id}}",
                        "channel_id": "{{param.channel_id}}",
                        "body": "Custodian reconciliation breaks require review: {{ $json.stdout }}",
                    },
                },
            ],
            "edges": [
                {"id": "e1", "source": "cr1", "sourceHandle": "main", "target": "cr2"},
                {"id": "e2", "source": "cr2", "sourceHandle": "warn", "target": "cr3"},
                {"id": "e3", "source": "cr2", "sourceHandle": "blocked", "target": "cr3"},
            ],
        },
    },
    {
        "id": "tpl_riscura_capital_calls",
        "name": "RisCura 4: Capital Call Notice & Cash-Flow Forecast",
        "description": "Inbound notice -> pm-docs ledger -> pm-cashflow-forecast -> Treasury Teams alert when due < 10 business days.",
        "parameters": [
            {"name": "team_id", "label": "Treasury Teams ID", "default": "treasury-team"},
            {"name": "channel_id", "label": "Treasury Channel ID", "default": "capital-calls"},
        ],
        "workflow": {
            "name": "Capital Call Notice & Forecast",
            "description": "Reads private markets capital calls with pm-docs, updates cash-flow forecast, and alerts treasury if due within 10 business days.",
            "settings": {
                "minutes_saved_per_run": 40,
                "controls": ["grounded-extraction", "ledger-reconciliation", "treasury-sla", "evidence-pack"],
            },
            "nodes": [
                {
                    "id": "cc1",
                    "type": "manual_trigger",
                    "name": "Capital Call Notice Inbox",
                    "x": 50,
                    "y": 190,
                    "config": {"payload": '{"due_business_days": 7, "fx": "", "inbox": "", "answers": ""}'},
                },
                {
                    "id": "cc2",
                    "type": "run_tool",
                    "name": "PM-Docs Notice Reader",
                    "x": 320,
                    "y": 190,
                    "config": {"tool_name": "real_pm_docs"},
                },
                {
                    "id": "cc3",
                    "type": "run_tool",
                    "name": "PM Cash-Flow Forecast",
                    "x": 590,
                    "y": 140,
                    "config": {"tool_name": "real_pm_cashflow_forecast"},
                },
                {
                    "id": "cc4",
                    "type": "if_branch",
                    "name": "Due < 10 Business Days?",
                    "x": 860,
                    "y": 140,
                    "config": {"left": "{{ $json.due_business_days }}", "operator": "lt", "right": "10"},
                },
                {
                    "id": "cc5",
                    "type": "ms_graph",
                    "name": "Alert Treasury on Teams",
                    "x": 1140,
                    "y": 100,
                    "config": {
                        "operation": "teams_post_message",
                        "team_id": "{{param.team_id}}",
                        "channel_id": "{{param.channel_id}}",
                        "body": "Urgent capital call due within 10 business days: {{ $json.stdout }}",
                    },
                },
                {
                    "id": "cc6",
                    "type": "human_approval",
                    "name": "PM-Docs Break / Review Queue",
                    "x": 590,
                    "y": 310,
                    "config": {
                        "title": "Review PM-Docs Notice / Statement Break",
                        "summary": "pm-docs flagged a notice or statement reconciliation break: {{ $json.stdout }}",
                        "required_approvers": 1,
                    },
                },
            ],
            "edges": [
                {"id": "e1", "source": "cc1", "sourceHandle": "main", "target": "cc2"},
                {"id": "e2", "source": "cc2", "sourceHandle": "ok", "target": "cc3"},
                {"id": "e3", "source": "cc2", "sourceHandle": "warn", "target": "cc6"},
                {"id": "e4", "source": "cc3", "sourceHandle": "ok", "target": "cc4"},
                {"id": "e5", "source": "cc4", "sourceHandle": "true", "target": "cc5"},
            ],
        },
    },
    {
        "id": "tpl_riscura_index_publication",
        "name": "RisCura 5: Index Publication & Committee Gate",
        "description": "idx calc -> gate (HOLD -> Index Committee review) -> release to SharePoint subscribers folder.",
        "parameters": [
            {"name": "subscribers_folder", "label": "Subscribers SharePoint Folder", "default": "Indices/Subscribers"},
        ],
        "workflow": {
            "name": "Index Publication",
            "description": "Calculates rules-based indices with idx calc, holds large moves for Index Committee approval, and publishes to subscribers folder.",
            "settings": {
                "minutes_saved_per_run": 35,
                "controls": ["divisor-continuity", "committee-hold-gate", "four-eyes"],
            },
            "nodes": [
                {
                    "id": "ix1",
                    "type": "schedule_trigger",
                    "name": "Daily Market Close Schedule",
                    "x": 50,
                    "y": 190,
                    "config": {"business_calendar": "T+0"},
                },
                {
                    "id": "ix2",
                    "type": "run_tool",
                    "name": "Index Engine (idx calc)",
                    "x": 320,
                    "y": 190,
                    "config": {"tool_name": "real_index_calc"},
                },
                {
                    "id": "ix3",
                    "type": "human_approval",
                    "name": "Index Committee Hold Review",
                    "x": 600,
                    "y": 290,
                    "config": {
                        "title": "Index Committee HOLD Confirmation",
                        "summary": "idx calc held publication due to large move / cap / stale quote: {{ $json.stdout }}",
                        "approver_hint": "Index Committee",
                        "required_approvers": 2,
                    },
                },
                {
                    "id": "ix4",
                    "type": "ms_graph",
                    "name": "Publish to Subscribers SharePoint",
                    "x": 900,
                    "y": 150,
                    "config": {
                        "operation": "sharepoint_upload_file",
                        "drive_path": "{{param.subscribers_folder}}/index_levels.csv",
                        "binary_property": "data",
                    },
                },
            ],
            "edges": [
                {"id": "e1", "source": "ix1", "sourceHandle": "main", "target": "ix2"},
                {"id": "e2", "source": "ix2", "sourceHandle": "ok", "target": "ix4"},
                {"id": "e3", "source": "ix2", "sourceHandle": "warn", "target": "ix3"},
                {"id": "e4", "source": "ix2", "sourceHandle": "blocked", "target": "ix3"},
                {"id": "e5", "source": "ix3", "sourceHandle": "approved", "target": "ix4"},
            ],
        },
    },
    {
        "id": "tpl_riscura_regulatory_watch",
        "name": "RisCura 6: Daily Regulatory & Issuer Watch",
        "description": "Daily reg-watch (+ issuer-watch) scan -> filter HIGH priority items -> Compliance Teams alert.",
        "parameters": [
            {"name": "team_id", "label": "Compliance Teams ID", "default": "compliance-team"},
            {"name": "channel_id", "label": "Compliance Channel ID", "default": "regulatory-alerts"},
        ],
        "workflow": {
            "name": "Daily Regulatory & Issuer Watch",
            "description": "Runs reg-watch daily and routes HIGH priority regulator or issuer items straight to Compliance in Teams.",
            "settings": {
                "minutes_saved_per_run": 30,
                "controls": ["regulatory-monitoring", "rule-based-routing"],
            },
            "nodes": [
                {
                    "id": "rw1",
                    "type": "schedule_trigger",
                    "name": "Daily 07:00 Schedule",
                    "x": 50,
                    "y": 190,
                    "config": {"cron": "0 7 * * 1-5"},
                },
                {
                    "id": "rw2",
                    "type": "run_tool",
                    "name": "Reg-Watch & Issuer-Watch",
                    "x": 320,
                    "y": 190,
                    "config": {"tool_name": "real_reg_watch"},
                },
                {
                    "id": "rw3",
                    "type": "if_branch",
                    "name": "Contains HIGH Priority?",
                    "x": 590,
                    "y": 190,
                    "config": {"left": "{{ $json.stdout }}", "operator": "contains", "right": "HIGH"},
                },
                {
                    "id": "rw4",
                    "type": "ms_graph",
                    "name": "Alert Compliance in Teams",
                    "x": 880,
                    "y": 140,
                    "config": {
                        "operation": "teams_post_message",
                        "team_id": "{{param.team_id}}",
                        "channel_id": "{{param.channel_id}}",
                        "body": "HIGH priority regulatory/issuer alert:\n{{ $json.stdout }}",
                    },
                },
            ],
            "edges": [
                {"id": "e1", "source": "rw1", "sourceHandle": "main", "target": "rw2"},
                {"id": "e2", "source": "rw2", "sourceHandle": "ok", "target": "rw3"},
                {"id": "e3", "source": "rw2", "sourceHandle": "warn", "target": "rw3"},
                {"id": "e4", "source": "rw3", "sourceHandle": "true", "target": "rw4"},
            ],
        },
    },
]


def seed_riscura_templates(store: Any) -> None:
    """Seed all 6 ready-made RisCura workflow templates into the Template Gallery."""
    existing = {t["id"] for t in store.list_templates()}
    for tpl in RISCURA_TEMPLATES:
        if tpl["id"] not in existing:
            store.save_template(
                tpl["name"],
                tpl["workflow"],
                tpl["parameters"],
                description=tpl["description"],
                template_id=tpl["id"],
            )
