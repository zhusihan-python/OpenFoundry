import json
import unittest

from smoke import (COLUMNS, HERE, ORDER_LINE_COLUMNS, ORDER_LINE_SCHEMA, columns_of, encode, expected, line_price_nodes,
                   materialize, numeric_unit_price, numeric_unit_price_schema, projection, published_schema,
                   refused_at_input)


class OrderLiveReplay(unittest.TestCase):
    def setUp(self):
        self.rows = [json.loads(line) for line in (HERE / "replay.ndjson").read_bytes().splitlines()]

    def test_first_batch(self):
        self.assertEqual(materialize([], self.rows[:3]), expected(1))

    def test_pinned_parent_and_partial_delta(self):
        self.assertEqual(materialize(expected(1), [dict(self.rows[0], offer_price="49.25"), *self.rows[3:]]), expected(2))

    def test_two_items_in_one_order(self):
        second = dict(self.rows[0], item_nr="NRPL0001-2")
        result = materialize([], [self.rows[0], second])
        self.assertEqual([row["order_nr"] for row in result], ["NRPL0001", "NRPL0001"])
        self.assertEqual(len({row["item_nr"] for row in result}), 2)

    def test_same_item_across_stores(self):
        first = dict(self.rows[0], offer_price="49.25", base_price=72, gmv_lcy=98.50)
        second = dict(first, _store_id="RPL02-NAE", offer_price="79.75", base_price=91, gmv_lcy=159.50)
        together = materialize([], [second, first])
        separate = materialize(materialize([], [first]), [second])
        self.assertEqual(together, separate)
        self.assertEqual([(r["store"], r["item_nr"], r["unit_price"]) for r in separate],
                         [("RPL01-NAE", "NRPL0001-1", "49.25"), ("RPL02-NAE", "NRPL0001-1", "79.75")])
        updated = materialize(separate, [dict(first, offer_price="50")])
        self.assertEqual(updated[0]["unit_price"], "50")
        self.assertEqual(updated[1], separate[1])

    def test_unattributed_order_line_is_rejected(self):
        row = dict(self.rows[0])
        del row["_store_id"]
        with self.assertRaisesRegex(ValueError, "missing source store"):
            materialize([], [row])

    def test_projection(self):
        for version, count, price in ((1, 3, "49"), (2, 5, "49.25")):
            rows = projection(version)
            self.assertEqual(list(rows[0]), COLUMNS)
            self.assertEqual(len({(row["store"], row["market"], row["item_nr"]) for row in rows}), count)
            self.assertEqual((rows[0]["item_nr"], rows[0]["currency"], rows[0]["unit_price"]),
                             ("NRPL0001-1", "AED", price))
            self.assertTrue(all(isinstance(row["unit_price"], str) for row in rows))

    def test_invalid_batch(self):
        for delta in ([self.rows[0], self.rows[0]], [dict(self.rows[0], currency_code="")],
                      [dict(self.rows[0], country_code="SA")], [dict(self.rows[0], offer_price="NaN")]):
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                materialize([], delta)


CONTRACT = {"file_format": "TEXT", "fields": [
    {"name": column, "type": "STRING", "nullable": False} for column in ORDER_LINE_COLUMNS]}


class OrderLineSchema(unittest.TestCase):
    def test_contract_is_fixed_and_matches_the_published_rows(self):
        for version in (1, 2):
            rows = [json.loads(line) for line in encode(expected(version)).splitlines()]
            # The published key order is the declared order, and every value is a string.
            self.assertEqual([list(row) for row in rows], [ORDER_LINE_COLUMNS] * len(rows))
            self.assertEqual(published_schema(expected(version)), CONTRACT)
            self.assertEqual(columns_of(encode(expected(version))), ORDER_LINE_SCHEMA)

    def test_empty_snapshot_declares_the_contract_columns(self):
        self.assertEqual(published_schema([]), CONTRACT)

    def test_unit_price_stays_a_string_when_it_changes(self):
        prices = [[row["unit_price"] for row in map(json.loads, encode(expected(v)).splitlines())] for v in (1, 2)]
        self.assertEqual(prices, [["49", "120", "30"], ["49.25", "120", "30", "25", "60"]])
        self.assertTrue(all(isinstance(price, str) for batch in prices for price in batch))

    def test_row_key_order_does_not_change_the_contract(self):
        reordered = [dict(reversed(list(row.items()))) for row in expected(1)]
        self.assertEqual(published_schema(reordered), CONTRACT)

    def test_rejects_missing_extra_and_mistyped_columns(self):
        missing = [{key: value for key, value in row.items() if key != "sku"} for row in expected(1)]
        extra = [dict(row, extra="x") for row in expected(1)]
        mistyped = [dict(expected(1)[0], unit_price=49.25)]
        for name, rows in (("missing", missing), ("extra", extra), ("mistyped", mistyped)):
            with self.subTest(rows=name), self.assertRaises(ValueError):
                published_schema(rows)
        # The independent reader derives what the bytes hold, so its answer
        # differs from the contract for such rows.
        for name, rows in (("missing", missing), ("extra", extra)):
            self.assertNotEqual(columns_of(encode(rows)), ORDER_LINE_SCHEMA, name)
        with self.assertRaises(ValueError):
            columns_of(encode(mistyped))


DIGEST = "a" * 64


class Graph:
    @staticmethod
    def graph_nodes(source, version, txn, out):
        return [{"id": "input", "config": {"dataset_id": source, "dataset_snapshot": {"branch": "main", "version": version, "transaction_id": txn}}},
                {"id": "output", "depends_on": ["input"]}]


class SchemaPin(unittest.TestCase):
    def test_pin_without_a_hash_declares_no_key(self):
        nodes = line_price_nodes(Graph(), "source", "out", {"version": 2, "transaction": "txn"})
        self.assertEqual(nodes[0]["config"]["dataset_snapshot"], {"branch": "main", "version": 2, "transaction_id": "txn"})

    def test_pin_with_a_hash_adds_the_key_to_the_input_snapshot_only(self):
        nodes = line_price_nodes(Graph(), "source", "out", {"version": 2, "transaction": "txn"}, DIGEST)
        self.assertEqual(nodes[0]["config"]["dataset_snapshot"],
                         {"branch": "main", "version": 2, "transaction_id": "txn", "expected_schema_hash": DIGEST})
        self.assertNotIn("expected_schema_hash", json.dumps(nodes[1:]))


NUMERIC = {"file_format": "TEXT", "fields": [
    {"name": column, "type": "DOUBLE" if column == "unit_price" else "STRING", "nullable": False} for column in ORDER_LINE_COLUMNS]}


class NumericUnitPrice(unittest.TestCase):
    def test_only_the_unit_price_changes_to_a_number(self):
        rows = numeric_unit_price(2)
        self.assertEqual([{key: value for key, value in row.items() if key != "unit_price"} for row in rows],
                         [{key: value for key, value in row.items() if key != "unit_price"} for row in expected(2)])
        self.assertEqual([row["unit_price"] for row in rows], [49.25, 120.0, 30.0, 25.0, 60.0])
        self.assertTrue(all(type(row["unit_price"]) is float for row in rows))
        # The published key order is the declared order, as for the string contract.
        self.assertEqual([list(row) for row in map(json.loads, encode(rows).splitlines())], [ORDER_LINE_COLUMNS] * len(rows))

    def test_declares_the_unit_price_as_double_and_the_rest_as_before(self):
        self.assertEqual(numeric_unit_price_schema(numeric_unit_price(2)), NUMERIC)

    def test_each_contract_refuses_the_rows_of_the_other(self):
        for name, declare, rows in (("string price", numeric_unit_price_schema, expected(2)),
                                    ("numeric price", published_schema, numeric_unit_price(2)),
                                    ("boolean price", numeric_unit_price_schema, [dict(row, unit_price=True) for row in numeric_unit_price(2)]),
                                    ("missing column", numeric_unit_price_schema,
                                     [{key: value for key, value in row.items() if key != "sku"} for row in numeric_unit_price(2)])):
            with self.subTest(rows=name), self.assertRaises(ValueError):
                declare(rows)


CROSSED = "batched_dataset_409_dataset_schema_transaction_mismatch"
REFUSED = ('dataset_input_load_failed: node "input" failed to load dataset ri.foundry.main.dataset.0: '
           'dataset_input_schema_rejected: ' + CROSSED + ': not the transaction of v1')


def outcome(status="failed", error=REFUSED, later=("cancelled", "cancelled"), resources=()):
    """One saved run as the report summarizes it: its status and its nodes."""
    return dict(status=status, nodes=[
        dict(node_id="input", status="failed", error=error, output_resources=list(resources)),
        dict(node_id="project-lines", status=later[0], output_resources=[]),
        dict(node_id="output", status=later[1], output_resources=[])])


class RefusedAtInput(unittest.TestCase):
    def test_accepts_a_run_refused_at_its_input_with_the_named_code(self):
        self.assertTrue(refused_at_input(outcome(), CROSSED))
        # Without a named code the refusal of another organization needs no status of its own.
        self.assertTrue(refused_at_input(outcome(error=REFUSED.replace(CROSSED, "batched_dataset_404: no such dataset"))))

    def test_requires_the_explicit_status_next_to_the_code(self):
        for code in ("batched_dataset_404_dataset_schema_transaction_mismatch", "dataset_schema_transaction_mismatch"):
            with self.subTest(code=code):
                self.assertFalse(refused_at_input(outcome(error=REFUSED.replace(CROSSED, code)), CROSSED))

    def test_requires_the_refusal_in_the_error_of_the_input_node(self):
        for name, before, after in (("not the load", "dataset_input_load_failed", "dataset_input_pipeline_failed"),
                                    ("not the schema", "dataset_input_schema_rejected", "dataset_input_rows_invalid")):
            with self.subTest(name=name):
                self.assertFalse(refused_at_input(outcome(error=REFUSED.replace(before, after)), CROSSED))

    def test_refuses_a_run_that_committed_an_output_or_whose_later_node_ran(self):
        for name, run in (("committed", outcome(resources=("committed",))),
                          ("later node succeeded", outcome(later=("succeeded", "succeeded"))),
                          ("later node failed", outcome(later=("cancelled", "failed"))),
                          ("run succeeded", outcome(status="succeeded")),
                          ("no node result", dict(status="failed", nodes=[]))):
            with self.subTest(run=name):
                self.assertFalse(refused_at_input(run, CROSSED))
