"""Schema-identical local ETL engine exporting every operation, dimension, and audit table."""

from datetime import datetime
import json
from pathlib import Path
from typing import Any

import pandas as pd

from src.schemas.event_schema import (
    OPERATION_CATALOG,
    STAND_CATALOG,
    classify_delay_bucket,
    validate_event_record,
)


def run_local_etl(
    raw_input_path: Path,
    curated_output_dir: Path,
    quarantine_output_dir: Path,
    powerbi_output_dir: Path,
) -> dict[str, int]:
    """Validate raw JSONL ground events and materialize Parquet + full Power BI star schema."""
    valid_rows: list[dict[str, Any]] = []
    quarantine_rows: list[dict[str, Any]] = []
    seen_event_ids: set[str] = set()

    with raw_input_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if not stripped:
                continue
            try:
                record = json.loads(stripped)
            except json.JSONDecodeError:
                quarantine_rows.append(
                    {
                        "raw_event_id": "UNPARSED",
                        "error_reason": "invalid_json",
                        "raw_payload": stripped,
                    }
                )
                continue

            is_valid, errors = validate_event_record(record)
            if not is_valid:
                raw_id = str(record.get("event_id", "UNKNOWN")) if isinstance(record, dict) else "UNKNOWN"
                quarantine_rows.append(
                    {
                        "raw_event_id": raw_id,
                        "error_reason": ";".join(errors),
                        "raw_payload": stripped,
                    }
                )
                continue

            event_id = record["event_id"]
            if event_id in seen_event_ids:
                continue
            seen_event_ids.add(event_id)

            sched_start = datetime.fromisoformat(record["scheduled_start"].replace("Z", "+00:00"))
            sched_end = datetime.fromisoformat(record["scheduled_end"].replace("Z", "+00:00"))
            act_start = datetime.fromisoformat(record["actual_start"].replace("Z", "+00:00"))
            act_end = datetime.fromisoformat(record["actual_end"].replace("Z", "+00:00"))
            scheduled_duration_min = round((sched_end - sched_start).total_seconds() / 60.0, 2)
            duration_min = round((act_end - act_start).total_seconds() / 60.0, 2)
            utilization_pct = round(
                (record["resource_units_assigned"] / record["resource_units_capacity"]) * 100.0,
                2,
            )

            enriched = dict(record)
            enriched["route"] = f"{record['origin_iata']}-{record['destination_iata']}"
            enriched["scheduled_duration_min"] = scheduled_duration_min
            enriched["turnaround_duration_min"] = duration_min
            enriched["duration_variance_min"] = round(duration_min - scheduled_duration_min, 2)
            enriched["delay_bucket"] = classify_delay_bucket(record["delay_minutes"])
            enriched["resource_utilization_pct"] = utilization_pct
            enriched["is_delayed"] = int(record["delay_minutes"] >= 15)
            enriched["event_date"] = sched_start.date().isoformat()
            enriched["scheduled_hour"] = sched_start.hour
            valid_rows.append(enriched)

    curated_output_dir.mkdir(parents=True, exist_ok=True)
    quarantine_output_dir.mkdir(parents=True, exist_ok=True)
    powerbi_output_dir.mkdir(parents=True, exist_ok=True)

    valid_df = pd.DataFrame(valid_rows)
    valid_df.to_parquet(curated_output_dir / "valid_events.parquet", index=False)

    quarantine_file = quarantine_output_dir / "invalid_events.jsonl"
    with quarantine_file.open("w", encoding="utf-8") as handle:
        for item in quarantine_rows:
            handle.write(json.dumps(item) + "\n")

    audit_records = [
        {
            "quarantine_id": f"QRN-{idx:04d}",
            "raw_event_id": item["raw_event_id"],
            "error_reason": item["error_reason"],
            "raw_payload": item["raw_payload"],
        }
        for idx, item in enumerate(quarantine_rows, start=1)
    ]
    pd.DataFrame(
        audit_records,
        columns=["quarantine_id", "raw_event_id", "error_reason", "raw_payload"],
    ).to_csv(powerbi_output_dir / "audit_quarantined_events.csv", index=False)

    pd.DataFrame(OPERATION_CATALOG).to_csv(
        powerbi_output_dir / "dim_operations.csv", index=False
    )
    pd.DataFrame(STAND_CATALOG).to_csv(powerbi_output_dir / "dim_stands.csv", index=False)

    if valid_df.empty:
        return {
            "valid_events": 0,
            "quarantined_events": len(quarantine_rows),
            "operation_type_rows": 0,
            "flight_rows": 0,
            "stand_rows": 0,
        }

    valid_df = valid_df.sort_values(["scheduled_start", "event_id"]).reset_index(drop=True)
    valid_df.to_csv(powerbi_output_dir / "fact_ground_operations.csv", index=False)

    op_summary = (
        valid_df.groupby("operation_type", as_index=False)
        .agg(
            total_operations=("event_id", "count"),
            completed_count=("event_status", lambda s: int((s == "COMPLETED").sum())),
            delayed_count=("event_status", lambda s: int((s == "DELAYED").sum())),
            in_progress_count=("event_status", lambda s: int((s == "IN_PROGRESS").sum())),
            avg_delay_min=("delay_minutes", lambda s: round(float(s.mean()), 2)),
            max_delay_min=("delay_minutes", "max"),
            avg_scheduled_duration_min=(
                "scheduled_duration_min",
                lambda s: round(float(s.mean()), 2),
            ),
            avg_actual_duration_min=(
                "turnaround_duration_min",
                lambda s: round(float(s.mean()), 2),
            ),
            total_units_assigned=("resource_units_assigned", "sum"),
            total_units_capacity=("resource_units_capacity", "sum"),
        )
        .sort_values("operation_type")
        .reset_index(drop=True)
    )
    op_summary["weighted_resource_utilization_pct"] = (
        (op_summary["total_units_assigned"] / op_summary["total_units_capacity"]) * 100.0
    ).round(2)

    flight_delays = (
        valid_df.groupby(
            [
                "flight_number",
                "airline_code",
                "aircraft_type",
                "origin_iata",
                "destination_iata",
                "stand_id",
                "terminal",
            ],
            as_index=False,
        )
        .agg(
            operation_count=("event_id", "count"),
            avg_delay_min=("delay_minutes", lambda s: round(float(s.mean()), 2)),
            max_delay_min=("delay_minutes", "max"),
            delayed_operations=("is_delayed", "sum"),
            avg_resource_utilization_pct=(
                "resource_utilization_pct",
                lambda s: round(float(s.mean()), 2),
            ),
            total_operation_minutes=(
                "turnaround_duration_min",
                lambda s: round(float(s.sum()), 2),
            ),
        )
        .sort_values(["stand_id", "flight_number"])
        .reset_index(drop=True)
    )

    stand_util = (
        valid_df.groupby(["stand_id", "terminal"], as_index=False)
        .agg(
            flights_served=("flight_number", "nunique"),
            total_operations=("event_id", "count"),
            avg_delay_min=("delay_minutes", lambda s: round(float(s.mean()), 2)),
            avg_resource_utilization_pct=(
                "resource_utilization_pct",
                lambda s: round(float(s.mean()), 2),
            ),
            assigned_sum=("resource_units_assigned", "sum"),
            capacity_sum=("resource_units_capacity", "sum"),
            delayed_event_rate_pct=("is_delayed", lambda s: round(float(s.mean()) * 100.0, 2)),
        )
        .sort_values("stand_id")
        .reset_index(drop=True)
    )
    stand_util["weighted_resource_utilization_pct"] = (
        (stand_util["assigned_sum"] / stand_util["capacity_sum"]) * 100.0
    ).round(2)
    stand_util = stand_util.drop(columns=["assigned_sum", "capacity_sum"])[
        [
            "stand_id",
            "terminal",
            "flights_served",
            "total_operations",
            "avg_delay_min",
            "avg_resource_utilization_pct",
            "weighted_resource_utilization_pct",
            "delayed_event_rate_pct",
        ]
    ]

    airline_summary = (
        valid_df.groupby("airline_code", as_index=False)
        .agg(
            flights_handled=("flight_number", "nunique"),
            total_operations=("event_id", "count"),
            avg_delay_min=("delay_minutes", lambda s: round(float(s.mean()), 2)),
            on_time_rate_pct=(
                "is_delayed",
                lambda s: round((1.0 - float(s.mean())) * 100.0, 2),
            ),
            avg_resource_utilization_pct=(
                "resource_utilization_pct",
                lambda s: round(float(s.mean()), 2),
            ),
        )
        .sort_values("airline_code")
        .reset_index(drop=True)
    )

    op_summary.to_csv(powerbi_output_dir / "agg_operation_type_summary.csv", index=False)
    flight_delays.to_csv(powerbi_output_dir / "fact_flight_delays.csv", index=False)
    stand_util.to_csv(powerbi_output_dir / "agg_stand_utilization.csv", index=False)
    airline_summary.to_csv(powerbi_output_dir / "agg_airline_summary.csv", index=False)

    return {
        "valid_events": len(valid_df),
        "quarantined_events": len(audit_records),
        "operation_type_rows": len(op_summary),
        "flight_rows": len(flight_delays),
        "stand_rows": len(stand_util),
    }
