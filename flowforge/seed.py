"""Starter workflows seeded into SQLite on first launch."""

from __future__ import annotations

from flowforge.storage import Store


def seed_if_empty(store: Store) -> None:
    if store.list_workflows():
        return

    store.save_workflow(
        {
            "id": "wf_fx_monitor",
            "name": "Live USD/ZAR FX Alert Pipeline",
            "description": "Fetches real live exchange rates from Coinbase, extracts ZAR & EUR, branches on threshold, and writes a local alert JSON.",
            "active": False,
            "nodes": [
                {
                    "id": "n1",
                    "type": "manual_trigger",
                    "name": "Start Check",
                    "x": 60,
                    "y": 190,
                    "config": {"payload": '{"base_currency": "USD", "alert_threshold_zar": 15.0}'},
                },
                {
                    "id": "n2",
                    "type": "http_request",
                    "name": "Fetch Live FX",
                    "x": 320,
                    "y": 190,
                    "config": {
                        "method": "GET",
                        "url": "https://api.coinbase.com/v2/exchange-rates?currency={{ $json.base_currency }}",
                        "headers": "{}",
                        "body": "",
                        "timeout": 15,
                    },
                },
                {
                    "id": "n3",
                    "type": "set_fields",
                    "name": "Extract Rates",
                    "x": 580,
                    "y": 190,
                    "config": {
                        "fields": '{"checked_at": "{{ $now }}", "usd_zar": "{{ $json.data.data.rates.ZAR }}", "usd_eur": "{{ $json.data.data.rates.EUR }}", "http_ok": "{{ $json.ok }}"}',
                        "keep_existing": False,
                    },
                },
                {
                    "id": "n4",
                    "type": "if_branch",
                    "name": "ZAR > 15?",
                    "x": 840,
                    "y": 190,
                    "config": {"left": "{{ $json.usd_zar }}", "operator": "gt", "right": "15"},
                },
                {
                    "id": "n5",
                    "type": "code_python",
                    "name": "Format Alert",
                    "x": 1120,
                    "y": 90,
                    "config": {
                        "code": "zar = round(float(item['usd_zar']), 2)\neur = round(float(item['usd_eur']), 4)\nresult = {'severity': 'HIGH', 'message': f'USD/ZAR is R{zar} (EUR {eur})', 'checked_at': item['checked_at'], 'usd_zar': zar}"
                    },
                },
                {
                    "id": "n6",
                    "type": "file_io",
                    "name": "Save Alert File",
                    "x": 1380,
                    "y": 90,
                    "config": {"operation": "write_json", "filename": "fx_alert.json", "content": ""},
                },
                {
                    "id": "n7",
                    "type": "set_fields",
                    "name": "Log Normal",
                    "x": 1120,
                    "y": 300,
                    "config": {"fields": '{"severity": "NORMAL", "note": "ZAR within normal band"}', "keep_existing": True},
                },
            ],
            "edges": [
                {"id": "e1", "source": "n1", "sourceHandle": "main", "target": "n2", "targetHandle": "main"},
                {"id": "e2", "source": "n2", "sourceHandle": "main", "target": "n3", "targetHandle": "main"},
                {"id": "e3", "source": "n3", "sourceHandle": "main", "target": "n4", "targetHandle": "main"},
                {"id": "e4", "source": "n4", "sourceHandle": "true", "target": "n5", "targetHandle": "main"},
                {"id": "e5", "source": "n5", "sourceHandle": "main", "target": "n6", "targetHandle": "main"},
                {"id": "e6", "source": "n4", "sourceHandle": "false", "target": "n7", "targetHandle": "main"},
            ],
        }
    )

    store.save_workflow(
        {
            "id": "wf_webhook_triage",
            "name": "Webhook Invoice Triage Router",
            "description": "Accepts live HTTP POST webhooks at /webhook/wf_webhook_triage, branches on invoice amount, and routes high-value items for review.",
            "active": True,
            "nodes": [
                {
                    "id": "w1",
                    "type": "webhook_trigger",
                    "name": "Incoming Webhook",
                    "x": 80,
                    "y": 190,
                    "config": {"sample_payload": '{"invoice_id": "INV-2026-089", "vendor": "Transnet Freight", "amount": 4250, "currency": "ZAR"}'},
                },
                {
                    "id": "w2",
                    "type": "if_branch",
                    "name": "Amount > 1000?",
                    "x": 360,
                    "y": 190,
                    "config": {"left": "{{ $json.amount }}", "operator": "gt", "right": "1000"},
                },
                {
                    "id": "w3",
                    "type": "set_fields",
                    "name": "Flag Manager Review",
                    "x": 660,
                    "y": 95,
                    "config": {
                        "fields": '{"queue": "manager_approval", "priority": "HIGH", "triaged_at": "{{ $now }}"}',
                        "keep_existing": True,
                    },
                },
                {
                    "id": "w4",
                    "type": "set_fields",
                    "name": "Auto-Approve",
                    "x": 660,
                    "y": 295,
                    "config": {
                        "fields": '{"queue": "auto_approved", "priority": "LOW", "triaged_at": "{{ $now }}"}',
                        "keep_existing": True,
                    },
                },
            ],
            "edges": [
                {"id": "we1", "source": "w1", "sourceHandle": "main", "target": "w2", "targetHandle": "main"},
                {"id": "we2", "source": "w2", "sourceHandle": "true", "target": "w3", "targetHandle": "main"},
                {"id": "we3", "source": "w2", "sourceHandle": "false", "target": "w4", "targetHandle": "main"},
            ],
        }
    )

    store.save_workflow(
        {
            "id": "wf_orders_sqlite",
            "name": "Batch Orders → Split, Filter & SQLite",
            "description": "Splits a batch of orders into individual items, filters high-value SKUs, and persists them into a local SQLite database.",
            "active": False,
            "nodes": [
                {
                    "id": "o1",
                    "type": "manual_trigger",
                    "name": "Order Batch",
                    "x": 60,
                    "y": 170,
                    "config": {
                        "payload": '{"orders": [{"sku": "PALLET-A1", "total": 1850, "priority": "high"}, {"sku": "BOX-C3", "total": 240, "priority": "low"}, {"sku": "CRATE-B2", "total": 3400, "priority": "high"}]}'
                    },
                },
                {
                    "id": "o2",
                    "type": "split_out",
                    "name": "Split Orders",
                    "x": 330,
                    "y": 170,
                    "config": {"field": "{{ $json.orders }}"},
                },
                {
                    "id": "o3",
                    "type": "filter_items",
                    "name": "High Value (>500)",
                    "x": 600,
                    "y": 170,
                    "config": {"left": "{{ $json.total }}", "operator": "gt", "right": "500"},
                },
                {
                    "id": "o4",
                    "type": "sql_query",
                    "name": "Insert to SQLite",
                    "x": 870,
                    "y": 170,
                    "config": {
                        "db_file": "ops_log.db",
                        "setup_sql": "CREATE TABLE IF NOT EXISTS high_orders (ts TEXT, sku TEXT, total REAL)",
                        "query": "INSERT INTO high_orders (ts, sku, total) VALUES (?, ?, ?)",
                        "params": '["{{ $now }}", "{{ $json.sku }}", "{{ $json.total }}"]',
                    },
                },
            ],
            "edges": [
                {"id": "oe1", "source": "o1", "sourceHandle": "main", "target": "o2", "targetHandle": "main"},
                {"id": "oe2", "source": "o2", "sourceHandle": "main", "target": "o3", "targetHandle": "main"},
                {"id": "oe3", "source": "o3", "sourceHandle": "main", "target": "o4", "targetHandle": "main"},
            ],
        }
    )
