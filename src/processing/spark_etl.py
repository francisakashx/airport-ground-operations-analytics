"""Apache Spark ETL job exporting operation-level, summary, dimension, and audit tables."""

import json
from pathlib import Path

import pandas as pd

from src.schemas.event_schema import (
    ALLOWED_OPERATIONS,
    ALLOWED_STATUSES,
    ALLOWED_TERMINALS,
    OPERATION_CATALOG,
    STAND_CATALOG,
    get_spark_event_schema,
)


def run_spark_etl(
    raw_input_path: Path,
    curated_output_dir: Path,
    quarantine_output_dir: Path,
    powerbi_output_dir: Path,
    app_name: str = "AirportGroundOpsETL",
    master: str = "local[*]",
) -> dict[str, int]:
    """Parse raw JSONL ground events with an explicit StructType and export Power BI tables."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        schema = get_spark_event_schema()
        raw_text = spark.read.text(str(raw_input_path))
        parsed = raw_text.select(
            F.col("value").alias("_raw_payload"),
            F.from_json(F.col("value"), schema, options={"mode": "PERMISSIVE"}).alias("evt"),
        )

        expanded = parsed.select("_raw_payload", "evt.*")
        is_valid = (
            F.col("event_id").isNotNull()
            & F.col("event_timestamp").isNotNull()
            & F.col("flight_number").rlike(r"^[A-Z0-9]{2}[0-9]{2,4}$")
            & F.col("stand_id").rlike(r"^S[0-9]{2}$")
            & F.col("terminal").isin(sorted(ALLOWED_TERMINALS))
            & F.col("operation_type").isin(sorted(ALLOWED_OPERATIONS))
            & F.col("event_status").isin(sorted(ALLOWED_STATUSES))
            & F.col("delay_minutes").between(-30, 720)
            & (F.col("resource_units_capacity") > 0)
            & (F.col("resource_units_assigned") >= 1)
            & (F.col("resource_units_assigned") <= F.col("resource_units_capacity"))
        )

        valid_df = (
            expanded.filter(is_valid)
            .drop("_raw_payload")
            .dropDuplicates(["event_id"])
            .withColumn("route", F.concat_ws("-", F.col("origin_iata"), F.col("destination_iata")))
            .withColumn(
                "scheduled_duration_min",
                F.round(
                    (F.unix_timestamp("scheduled_end") - F.unix_timestamp("scheduled_start")) / 60.0,
                    2,
                ),
            )
            .withColumn(
                "turnaround_duration_min",
                F.round(
                    (F.unix_timestamp("actual_end") - F.unix_timestamp("actual_start")) / 60.0,
                    2,
                ),
            )
            .withColumn(
                "duration_variance_min",
                F.round(F.col("turnaround_duration_min") - F.col("scheduled_duration_min"), 2),
            )
            .withColumn(
                "delay_bucket",
                F.when(F.col("delay_minutes") <= 0, "On Time (<=0 min)")
                .when(F.col("delay_minutes") < 15, "Minor (1-14 min)")
                .when(F.col("delay_minutes") < 30, "Moderate (15-29 min)")
                .otherwise("Severe (30+ min)"),
            )
            .withColumn(
                "resource_utilization_pct",
                F.round(
                    (F.col("resource_units_assigned") / F.col("resource_units_capacity")) * 100.0,
                    2,
                ),
            )
            .withColumn("is_delayed", F.when(F.col("delay_minutes") >= 15, 1).otherwise(0))
            .withColumn("event_date", F.to_date("scheduled_start"))
            .withColumn("scheduled_hour", F.hour("scheduled_start"))
            .orderBy("scheduled_start", "event_id")
        )
        invalid_df = expanded.filter(~is_valid).select("_raw_payload")

        curated_output_dir.mkdir(parents=True, exist_ok=True)
        quarantine_output_dir.mkdir(parents=True, exist_ok=True)
        powerbi_output_dir.mkdir(parents=True, exist_ok=True)

        valid_df.write.mode("overwrite").parquet(str(curated_output_dir / "valid_events.parquet"))
        invalid_df.write.mode("overwrite").text(str(quarantine_output_dir / "invalid_events"))

        op_summary = (
            valid_df.groupBy("operation_type")
            .agg(
                F.count("*").alias("total_operations"),
                F.sum(F.when(F.col("event_status") == "COMPLETED", 1).otherwise(0)).alias(
                    "completed_count"
                ),
                F.sum(F.when(F.col("event_status") == "DELAYED", 1).otherwise(0)).alias(
                    "delayed_count"
                ),
                F.sum(F.when(F.col("event_status") == "IN_PROGRESS", 1).otherwise(0)).alias(
                    "in_progress_count"
                ),
                F.round(F.avg("delay_minutes"), 2).alias("avg_delay_min"),
                F.max("delay_minutes").alias("max_delay_min"),
                F.round(F.avg("scheduled_duration_min"), 2).alias("avg_scheduled_duration_min"),
                F.round(F.avg("turnaround_duration_min"), 2).alias("avg_actual_duration_min"),
                F.sum("resource_units_assigned").alias("total_units_assigned"),
                F.sum("resource_units_capacity").alias("total_units_capacity"),
                F.round(
                    F.sum("resource_units_assigned") / F.sum("resource_units_capacity") * 100.0,
                    2,
                ).alias("weighted_resource_utilization_pct"),
            )
            .orderBy("operation_type")
        )

        flight_delays = (
            valid_df.groupBy(
                "flight_number",
                "airline_code",
                "aircraft_type",
                "origin_iata",
                "destination_iata",
                "stand_id",
                "terminal",
            )
            .agg(
                F.count("*").alias("operation_count"),
                F.round(F.avg("delay_minutes"), 2).alias("avg_delay_min"),
                F.max("delay_minutes").alias("max_delay_min"),
                F.sum("is_delayed").alias("delayed_operations"),
                F.round(F.avg("resource_utilization_pct"), 2).alias("avg_resource_utilization_pct"),
                F.round(F.sum("turnaround_duration_min"), 2).alias("total_operation_minutes"),
            )
            .orderBy("stand_id", "flight_number")
        )

        stand_util = (
            valid_df.groupBy("stand_id", "terminal")
            .agg(
                F.countDistinct("flight_number").alias("flights_served"),
                F.count("*").alias("total_operations"),
                F.round(F.avg("delay_minutes"), 2).alias("avg_delay_min"),
                F.round(F.avg("resource_utilization_pct"), 2).alias("avg_resource_utilization_pct"),
                F.round(
                    F.sum("resource_units_assigned") / F.sum("resource_units_capacity") * 100.0,
                    2,
                ).alias("weighted_resource_utilization_pct"),
                F.round(F.avg("is_delayed") * 100.0, 2).alias("delayed_event_rate_pct"),
            )
            .orderBy("stand_id")
        )

        airline_summary = (
            valid_df.groupBy("airline_code")
            .agg(
                F.countDistinct("flight_number").alias("flights_handled"),
                F.count("*").alias("total_operations"),
                F.round(F.avg("delay_minutes"), 2).alias("avg_delay_min"),
                F.round((1.0 - F.avg("is_delayed")) * 100.0, 2).alias("on_time_rate_pct"),
                F.round(F.avg("resource_utilization_pct"), 2).alias("avg_resource_utilization_pct"),
            )
            .orderBy("airline_code")
        )

        valid_df.toPandas().to_csv(powerbi_output_dir / "fact_ground_operations.csv", index=False)
        op_summary.toPandas().to_csv(
            powerbi_output_dir / "agg_operation_type_summary.csv", index=False
        )
        flight_delays.toPandas().to_csv(powerbi_output_dir / "fact_flight_delays.csv", index=False)
        stand_util.toPandas().to_csv(powerbi_output_dir / "agg_stand_utilization.csv", index=False)
        airline_summary.toPandas().to_csv(
            powerbi_output_dir / "agg_airline_summary.csv", index=False
        )
        pd.DataFrame(OPERATION_CATALOG).to_csv(
            powerbi_output_dir / "dim_operations.csv", index=False
        )
        pd.DataFrame(STAND_CATALOG).to_csv(powerbi_output_dir / "dim_stands.csv", index=False)

        audit_rows = []
        for idx, row in enumerate(invalid_df.collect(), start=1):
            payload = row["_raw_payload"]
            raw_evt_id = "UNKNOWN"
            try:
                decoded = json.loads(payload)
                if isinstance(decoded, dict):
                    raw_evt_id = str(decoded.get("event_id", "UNKNOWN"))
            except json.JSONDecodeError:
                pass
            audit_rows.append(
                {
                    "quarantine_id": f"QRN-{idx:04d}",
                    "raw_event_id": raw_evt_id,
                    "error_reason": "schema_or_domain_validation_failed",
                    "raw_payload": payload,
                }
            )
        pd.DataFrame(
            audit_rows,
            columns=["quarantine_id", "raw_event_id", "error_reason", "raw_payload"],
        ).to_csv(powerbi_output_dir / "audit_quarantined_events.csv", index=False)

        return {
            "valid_events": valid_df.count(),
            "quarantined_events": len(audit_rows),
            "operation_type_rows": op_summary.count(),
            "flight_rows": flight_delays.count(),
            "stand_rows": stand_util.count(),
        }
    finally:
        spark.stop()
