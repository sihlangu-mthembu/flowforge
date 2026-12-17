"""45+ tests for FlowForge's E1 safe expression engine (simpleeval + jmespath + $date)."""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from flowforge.expressions import ExpressionError, eval_expr, resolve_value  # noqa: E402


class TestExpressionEngineE1(unittest.TestCase):
    def setUp(self) -> None:
        self.item = {
            "amount": 1000,
            "tax": 0.15,
            "name": "  sihlangu mthembu  ",
            "tags": ["ops", "finance", "ops"],
            "nested": {"deep": {"val": 42}},
            "orders": [{"id": "A", "price": 100}, {"id": "B", "price": 250}],
            "empty": None,
            "flag": True,
        }
        self.all_items = [self.item, {"amount": 2500, "name": "second"}]
        self.nodes = {
            "Fetch": [{"rate": 18.5, "ccy": "ZAR"}, {"rate": 19.2, "ccy": "EUR"}],
        }
        self.secrets = {"API_KEY": "sk-secret-999"}
        self.wf = {"id": "wf_demo", "name": "Demo Flow"}

    def ev(self, expr: str, **kw):
        return eval_expr(
            expr,
            kw.pop("item", self.item),
            kw.pop("node_outputs", self.nodes),
            kw.pop("secrets", self.secrets),
            items=kw.pop("items", self.all_items),
            workflow=kw.pop("workflow", self.wf),
            execution_id=kw.pop("execution_id", "ex_abc123"),
            **kw,
        )

    # --- Arithmetic (1–8) ---
    def test_01_mul_float(self) -> None:
        self.assertAlmostEqual(self.ev("$json.amount * 1.15"), 1150.0)

    def test_02_add_sub(self) -> None:
        self.assertEqual(self.ev("$json.amount + 250 - 50"), 1200)

    def test_03_div_and_floor_div(self) -> None:
        self.assertEqual(self.ev("$json.amount / 4"), 250.0)
        self.assertEqual(self.ev("17 // 5"), 3)

    def test_04_modulo_and_power(self) -> None:
        self.assertEqual(self.ev("17 % 5"), 2)
        self.assertEqual(self.ev("2 ** 8"), 256)

    def test_05_parentheses_precedence(self) -> None:
        self.assertAlmostEqual(self.ev("round($json.amount * (1 + $json.tax), 2)"), 1150.0)

    def test_06_negative_unary(self) -> None:
        self.assertEqual(self.ev("-$json.amount + 200"), -800)

    def test_07_power_dos_blocked(self) -> None:
        with self.assertRaises(ExpressionError):
            self.ev("9 ** 999")

    def test_08_zero_div_raises_named_error(self) -> None:
        with self.assertRaises(ExpressionError) as ctx:
            self.ev("10 / 0", field_name="ratio")
        self.assertIn("ratio", str(ctx.exception))
        self.assertIn("10 / 0", str(ctx.exception))

    # --- Conditionals: JS ternary & Python if/else (9–14) ---
    def test_09_js_ternary_true(self) -> None:
        self.assertEqual(self.ev("$json.amount >= 1000 ? 'big' : 'small'"), "big")

    def test_10_js_ternary_false(self) -> None:
        self.assertEqual(self.ev("$json.amount > 1000 ? 'big' : 'small'"), "small")

    def test_11_js_ternary_nested(self) -> None:
        self.assertEqual(self.ev("$json.amount > 2000 ? 'xl' : $json.amount >= 1000 ? 'md' : 'sm'"), "md")

    def test_12_js_ternary_preserves_colons_in_strings(self) -> None:
        self.assertEqual(self.ev("$json.flag ? 'https://a.com:8080' : 'http://b.com:90'"), "https://a.com:8080")

    def test_13_python_conditional_expr(self) -> None:
        self.assertEqual(self.ev("'vip' if $json.amount >= 1000 else 'std'"), "vip")

    def test_14_boolean_logic_and_or_not(self) -> None:
        self.assertTrue(self.ev("$json.flag and $json.amount == 1000"))
        self.assertFalse(self.ev("not $json.flag"))

    # --- Missing paths & None tolerance (15–20) ---
    def test_15_missing_top_level_key_returns_none(self) -> None:
        self.assertIsNone(self.ev("$json.nonexistent"))

    def test_16_missing_deep_nested_path_returns_none(self) -> None:
        self.assertIsNone(self.ev("$json.nonexistent.deep.leaf"))

    def test_17_none_subscript_returns_none(self) -> None:
        self.assertIsNone(self.ev("$json.empty[0].price"))

    def test_18_list_index_out_of_bounds_returns_none(self) -> None:
        self.assertIsNone(self.ev("$json.orders[99].price"))

    def test_19_get_helper_with_default(self) -> None:
        self.assertEqual(self.ev("get($json, 'nested.deep.val', 0)"), 42)
        self.assertEqual(self.ev("get($json, 'missing.path', 'fallback')"), "fallback")

    def test_20_coalesce_helper(self) -> None:
        self.assertEqual(self.ev("coalesce($json.empty, '', $json.amount)"), 1000)

    # --- Context variables: $input, $node, $now, $today, $workflow, $execution, $runIndex, $secret, $env (21–31) ---
    def test_21_input_all_and_first(self) -> None:
        self.assertEqual(len(self.ev("$input.all()")), 2)
        self.assertEqual(self.ev("$input.first().amount"), 1000)
        self.assertEqual(self.ev("$input.last().amount"), 2500)

    def test_22_node_all_first_item_json(self) -> None:
        self.assertEqual(len(self.ev('$node["Fetch"].all()')), 2)
        self.assertEqual(self.ev('$node["Fetch"].first().rate'), 18.5)
        self.assertEqual(self.ev('$node["Fetch"].json.ccy'), "ZAR")
        self.assertEqual(self.ev('$node["Fetch"].item.ccy', run_index=1), "EUR")

    def test_23_missing_node_ref_is_safe(self) -> None:
        self.assertEqual(self.ev('$node["Missing"].all()'), [])
        self.assertIsNone(self.ev('$node["Missing"].first().rate'))

    def test_24_now_and_today(self) -> None:
        self.assertIn("T", self.ev("$now"))
        self.assertRegex(self.ev("$today"), r"^\d{4}-\d{2}-\d{2}$")

    def test_25_workflow_and_execution_meta(self) -> None:
        self.assertEqual(self.ev("$workflow.id"), "wf_demo")
        self.assertEqual(self.ev("$workflow.name"), "Demo Flow")
        self.assertEqual(self.ev("$execution.id"), "ex_abc123")

    def test_26_run_index(self) -> None:
        self.assertEqual(self.ev("$runIndex", run_index=3), 3)

    def test_27_secret_lookup_and_missing(self) -> None:
        self.assertEqual(self.ev("$secret.API_KEY"), "sk-secret-999")
        self.assertEqual(self.ev("$secret.NO_SUCH_SECRET"), "")

    def test_28_env_lookup(self) -> None:
        os.environ["_FF_TEST_ENV"] = "local_ok"
        try:
            self.assertEqual(self.ev("$env._FF_TEST_ENV"), "local_ok")
        finally:
            os.environ.pop("_FF_TEST_ENV", None)

    def test_29_dollar_inside_string_literal_not_rewritten(self) -> None:
        self.assertEqual(self.ev("'$json.amount is literal'"), "$json.amount is literal")

    # --- Date helpers (30–33) ---
    def test_30_date_plus_days_format(self) -> None:
        self.assertEqual(self.ev("$date('2026-01-10').plus(days=5).format('YYYY-MM-DD')"), "2026-01-15")

    def test_31_date_minus_hours_format(self) -> None:
        self.assertEqual(self.ev("$date('2026-06-01T12:00:00Z').minus(hours=3).format('YYYY-MM-DD HH:mm')"), "2026-06-01 09:00")

    def test_32_date_iso_and_parts(self) -> None:
        self.assertEqual(self.ev("$date('2026-12-25').year"), 2026)
        self.assertEqual(self.ev("$date('2026-12-25').month"), 12)
        self.assertEqual(self.ev("$date('2026-12-25').day"), 25)

    def test_33_date_strftime_format(self) -> None:
        self.assertEqual(self.ev("$date('2026-03-04').format('%Y/%m/%d')"), "2026/03/04")

    # --- String, List, and JMESPath helpers (34–41) ---
    def test_34_string_helpers(self) -> None:
        self.assertEqual(self.ev("upper(strip($json.name))"), "SIHLANGU MTHEMBU")
        self.assertEqual(self.ev("title(strip($json.name))"), "Sihlangu Mthembu")
        self.assertEqual(self.ev("lower('HELLO')"), "hello")
        self.assertEqual(self.ev("replace('a-b-c', '-', '_')"), "a_b_c")

    def test_35_string_methods_on_values(self) -> None:
        self.assertEqual(self.ev("$json.name.strip().upper()"), "SIHLANGU MTHEMBU")

    def test_36_list_helpers_len_unique_sorted_sum(self) -> None:
        self.assertEqual(self.ev("len($json.tags)"), 3)
        self.assertEqual(self.ev("unique($json.tags)"), ["ops", "finance"])
        self.assertEqual(self.ev("sorted([3, 1, 2])"), [1, 2, 3])
        self.assertEqual(self.ev("sum([10, 20, 30])"), 60)

    def test_37_join_split_flatten(self) -> None:
        self.assertEqual(self.ev("join(', ', unique($json.tags))"), "ops, finance")
        self.assertEqual(self.ev("split('a,b,c', ',')"), ["a", "b", "c"])
        self.assertEqual(self.ev("flatten([[1, 2], [3]])"), [1, 2, 3])

    def test_38_jmespath_query(self) -> None:
        self.assertEqual(self.ev("$jmespath($json, 'orders[].price')"), [100, 250])
        self.assertEqual(self.ev("sum($jmespath($json, 'orders[].price'))"), 350)

    def test_39_keys_values_first_last(self) -> None:
        self.assertEqual(self.ev("first($json.orders).id"), "A")
        self.assertEqual(self.ev("last($json.orders).id"), "B")
        self.assertIn("deep", self.ev("keys($json.nested)"))

    # --- Template resolution & type preservation (40–42) ---
    def test_40_resolve_value_preserves_native_type(self) -> None:
        res = resolve_value("{{ $json.amount * 2 }}", self.item, self.nodes, self.secrets)
        self.assertIsInstance(res, int)
        self.assertEqual(res, 2000)

    def test_41_resolve_value_interpolates_multiple_expressions(self) -> None:
        res = resolve_value(
            "Total R{{ round($json.amount * 1.15, 2) }} ({{ upper(strip($json.name)) }})",
            self.item,
            self.nodes,
            self.secrets,
        )
        self.assertEqual(res, "Total R1150.0 (SIHLANGU MTHEMBU)")

    def test_42_resolve_value_nested_dict_tracks_field_name_in_error(self) -> None:
        with self.assertRaises(ExpressionError) as ctx:
            resolve_value({"bad_field": "{{ 1 + * 2 }}"}, self.item, self.nodes, self.secrets)
        self.assertIn("bad_field", str(ctx.exception))
        self.assertIn("1 + * 2", str(ctx.exception))

    # --- Security: dunder & escape blocking (43–45) ---
    def test_43_dunder_attribute_blocked(self) -> None:
        with self.assertRaises(ExpressionError):
            self.ev("().__class__")

    def test_44_subclasses_escape_blocked(self) -> None:
        with self.assertRaises(ExpressionError):
            self.ev("().__class__.__mro__[1].__subclasses__()")

    def test_45_import_call_blocked(self) -> None:
        with self.assertRaises(ExpressionError):
            self.ev("__import__('os').system('echo hi')")


if __name__ == "__main__":
    unittest.main()
