"""Unit and integration tests covering schema validation, all operations, and Power BI exports."""

from pathlib import Path
import tempfile
import unittest

import pandas as pd

from src.processing.local_etl import run_local_etl
from src.producer.event_generator import generate_ground_events, write_events_jsonl
from src.schemas.event_schema import ALLOWED_OPERATIONS, ALLOWED_STATUSES, validate_event_record


class GroundOpsPipelineTests(unittest.TestCase):
    def test_valid_event_passes_explicit_schema(self) -> None:
        events = generate_ground_events(num_flights=2, seed=7, include_malformed=0)
        self.assertEqual(len(events), 10)
        for event in events:
            ok, errors = validate_event_record(event)
            self.assertTrue(ok, f"Unexpected validation errors: {errors}")

    def test_malformed_event_is_rejected(self) -> None:
        events = generate_ground_events(num_flights=1, seed=7, include_malformed=1)
        ok, errors = validate_event_record(events[-1])
        self.assertFalse(ok)
        self.assertGreaterEqual(len(errors), 3)

    def test_local_etl_exports_every_operation_dimension_and_quarantine(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = root / "raw" / "events.jsonl"
            events = generate_ground_events(num_flights=10, seed=11, include_malformed=2)
            # Duplicate the first valid event to verify deduplication by event_id
            events.append(dict(events[0]))
            write_events_jsonl(events, raw)

            powerbi_dir = root / "powerbi"
            stats = run_local_etl(
                raw_input_path=raw,
                curated_output_dir=root / "curated",
                quarantine_output_dir=root / "quarantine",
                powerbi_output_dir=powerbi_dir,
            )
            self.assertEqual(stats["valid_events"], 50)
            self.assertEqual(stats["quarantined_events"], 2)
            self.assertEqual(stats["operation_type_rows"], 5)

            ops_df = pd.read_csv(powerbi_dir / "fact_ground_operations.csv")
            self.assertEqual(len(ops_df), 50)
            self.assertEqual(set(ops_df["operation_type"]), set(ALLOWED_OPERATIONS))
            self.assertEqual(set(ops_df["event_status"]), set(ALLOWED_STATUSES))

            op_summary = pd.read_csv(powerbi_dir / "agg_operation_type_summary.csv")
            self.assertEqual(int(op_summary["total_operations"].sum()), 50)

            audit_df = pd.read_csv(powerbi_dir / "audit_quarantined_events.csv")
            self.assertEqual(len(audit_df), 2)

            stand_df = pd.read_csv(powerbi_dir / "agg_stand_utilization.csv")
            flight_df = pd.read_csv(powerbi_dir / "fact_flight_delays.csv")
            self.assertEqual(int(stand_df["total_operations"].sum()), 50)
            self.assertEqual(int(flight_df["operation_count"].sum()), 50)


if __name__ == "__main__":
    unittest.main()
