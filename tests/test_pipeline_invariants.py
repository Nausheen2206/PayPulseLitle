import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import hbase_writer
import train_model


class HBaseWriterTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        hbase_writer.INDEX_PATH = Path(self.temp_dir.name) / "index.sqlite"
        self.db = hbase_writer.init_index()
        self.mutations = {}
        self.payment = {
            "event_id": "payment-event",
            "source_topic": "payments",
            "transaction_id": "TXN-TEST-1",
            "customer_id": "C0001",
            "merchant_id": "M001",
            "event_time": datetime(2026, 10, 20, 12, 0, tzinfo=timezone.utc),
            "amount": 450.0,
            "currency": "INR",
            "rail": "UPI",
            "bank": "SBI",
            "status": "INITIATED",
            "device_id": "D0001",
            "device_os": "Android",
            "is_new_device": False,
            "city": "Pune",
            "latitude": 18.52,
            "longitude": 73.86,
        }

    def tearDown(self):
        self.db.close()
        self.temp_dir.cleanup()

    def test_response_before_payment_is_merged_and_duplicate_is_idempotent(self):
        response = {
            "event_id": "bank-event",
            "source_topic": "bank_responses",
            "transaction_id": self.payment["transaction_id"],
            "event_time": datetime(
                2026, 10, 20, 12, 0, 1, tzinfo=timezone.utc
            ),
            "bank": "SBI",
            "rail": "UPI",
            "status": "DEBIT_SUCCESS",
            "response_code": "00",
            "response_time_ms": 600,
        }

        hbase_writer.apply_event(self.db, response, self.mutations)
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM pending_events").fetchone()[0],
            1,
        )
        hbase_writer.apply_event(self.db, self.payment, self.mutations)
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM pending_events").fetchone()[0],
            0,
        )

        row_key = self.db.execute(
            "SELECT row_key FROM transaction_keys WHERE transaction_id = ?",
            (self.payment["transaction_id"],),
        ).fetchone()[0]
        self.assertEqual(
            row_key,
            hbase_writer.transaction_row_key(
                self.payment["customer_id"],
                self.payment["event_time"],
                self.payment["transaction_id"],
            ),
        )
        transaction_cells = self.mutations[("transactions", row_key)]
        self.assertEqual(transaction_cells[b"d:amount"], b"450.0")
        self.assertEqual(transaction_cells[b"b:status"], b"DEBIT_SUCCESS")
        self.assertEqual(
            self.mutations[("customer_behavior", b"C0001")][b"h:h12"],
            b"1",
        )

        hbase_writer.apply_event(self.db, self.payment, self.mutations)
        self.assertEqual(
            self.db.execute(
                "SELECT event_count FROM customer_hour_counts "
                "WHERE customer_id = ? AND hour = ?",
                ("C0001", "12"),
            ).fetchone()[0],
            1,
        )

    def test_reconciliation_break_before_payment_is_deferred_and_merged(self):
        reconciliation_break = {
            "transaction_id": self.payment["transaction_id"],
            "bank": "SBI",
            "rail": "UPI",
            "debit_time": datetime(
                2026, 10, 20, 12, 0, 1, tzinfo=timezone.utc
            ),
            "break_type": "MISSING_SETTLEMENT",
        }

        applied = hbase_writer.record_reconciliation_break(
            self.db, reconciliation_break, self.mutations
        )
        self.assertFalse(applied)
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM pending_breaks").fetchone()[0],
            1,
        )

        hbase_writer.apply_event(self.db, self.payment, self.mutations)

        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM pending_breaks").fetchone()[0],
            0,
        )
        row_key = self.db.execute(
            "SELECT row_key FROM transaction_keys WHERE transaction_id = ?",
            (self.payment["transaction_id"],),
        ).fetchone()[0]
        transaction_cells = self.mutations[("transactions", row_key)]
        self.assertEqual(
            transaction_cells[b"s:status"],
            b"MISSING_SETTLEMENT",
        )
        self.assertEqual(
            transaction_cells[b"s:break_type"],
            b"MISSING_SETTLEMENT",
        )


class ProjectArtifactTests(unittest.TestCase):
    def test_ml_features_exclude_outcomes(self):
        self.assertFalse(
            train_model.FORBIDDEN_FEATURES.intersection(
                train_model.FEATURE_INPUTS
            )
        )
        self.assertEqual(
            train_model.FEATURE_INPUTS,
            [
                "bank",
                "rail",
                "amount",
                "hour",
                "is_new_device_numeric",
                "bank_recent_failure_rate",
            ],
        )

    def test_etl_accounting_identity(self):
        audit_path = Path("data/etl_audit.json")
        if not audit_path.is_file():
            self.skipTest("Run etl.py to create data/etl_audit.json")
        totals = json.loads(audit_path.read_text(encoding="utf-8"))
        for topic, values in totals.items():
            with self.subTest(topic=topic):
                self.assertEqual(
                    values["input"],
                    values["valid"]
                    + values["quarantined"]
                    + values["duplicates"],
                )

    def test_gold_labels_match_simulator_ground_truth(self):
        labels_path = Path("data/live_labels.jsonl")
        warehouse_path = Path("data/warehouse.duckdb")
        if not labels_path.is_file() or not warehouse_path.is_file():
            self.skipTest("Run etl.py to build the warehouse and labels.")

        ground_truth = {}
        with labels_path.open(encoding="utf-8") as records:
            for line in records:
                record = json.loads(line)
                ground_truth[record["transaction_id"]] = record

        connection = duckdb.connect(str(warehouse_path), read_only=True)
        try:
            transactions = connection.execute(
                "SELECT transaction_id, label, failed FROM transactions"
            ).fetchall()
        finally:
            connection.close()

        self.assertTrue(transactions)
        mismatches = [
            (transaction_id, label, failed, ground_truth.get(transaction_id))
            for transaction_id, label, failed in transactions
            if ground_truth.get(transaction_id) is None
            or label != ground_truth[transaction_id]["label"]
            or failed != ground_truth[transaction_id]["failed"]
        ]
        self.assertFalse(
            mismatches,
            f"{len(mismatches)} batch transactions differ from ground truth; "
            f"examples: {mismatches[:5]}",
        )


class DashboardIntegrationTests(unittest.TestCase):
    def test_duckdb_report_data_loads(self):
        import app
        breaks, bank_health, tpm, merchants = app.load_report_data()
        self.assertFalse(breaks.empty)
        self.assertFalse(bank_health.empty)
        self.assertFalse(tpm.empty)
        self.assertFalse(merchants.empty)

    def test_hbase_live_ops_loads(self):
        import app
        tpm, risky, avoid_flags = app.load_hbase_live()
        self.assertIsInstance(tpm, list)
        self.assertIsInstance(risky, list)
        self.assertIsInstance(avoid_flags, list)
        if risky:
            top = risky[0]
            self.assertIn("fail_prob", top)
            self.assertIn("transaction_id", top)
            self.assertGreaterEqual(top["fail_prob"], 0.0)
            self.assertLessEqual(top["fail_prob"], 1.0)


if __name__ == "__main__":
    unittest.main()
