"""Explicit schema contract and reference metadata shared across Spark and local ETL."""

from datetime import datetime
import re
from typing import Any

REQUIRED_FIELDS: tuple[str, ...] = (
    "event_id",
    "event_timestamp",
    "flight_number",
    "airline_code",
    "aircraft_type",
    "origin_iata",
    "destination_iata",
    "stand_id",
    "terminal",
    "operation_type",
    "scheduled_start",
    "actual_start",
    "scheduled_end",
    "actual_end",
    "delay_minutes",
    "resource_units_assigned",
    "resource_units_capacity",
    "event_status",
)

OPERATION_CATALOG: tuple[dict[str, Any], ...] = (
    {
        "operation_type": "BAGGAGE_HANDLING",
        "operation_label": "Baggage Handling",
        "standard_sequence": 1,
        "planned_duration_min": 22,
        "unit_capacity": 4,
    },
    {
        "operation_type": "REFUELING",
        "operation_label": "Refueling",
        "standard_sequence": 2,
        "planned_duration_min": 18,
        "unit_capacity": 2,
    },
    {
        "operation_type": "CATERING",
        "operation_label": "Catering",
        "standard_sequence": 3,
        "planned_duration_min": 20,
        "unit_capacity": 2,
    },
    {
        "operation_type": "CLEANING",
        "operation_label": "Cabin Cleaning",
        "standard_sequence": 4,
        "planned_duration_min": 24,
        "unit_capacity": 3,
    },
    {
        "operation_type": "PUSHBACK",
        "operation_label": "Pushback & Towing",
        "standard_sequence": 5,
        "planned_duration_min": 8,
        "unit_capacity": 2,
    },
)

STAND_CATALOG: tuple[dict[str, str], ...] = (
    {"stand_id": "S01", "terminal": "T1"},
    {"stand_id": "S02", "terminal": "T1"},
    {"stand_id": "S03", "terminal": "T1"},
    {"stand_id": "S04", "terminal": "T1"},
    {"stand_id": "S05", "terminal": "T2"},
    {"stand_id": "S06", "terminal": "T2"},
    {"stand_id": "S07", "terminal": "T2"},
    {"stand_id": "S08", "terminal": "T2"},
)

ALLOWED_TERMINALS = frozenset(row["terminal"] for row in STAND_CATALOG)
ALLOWED_OPERATIONS = frozenset(row["operation_type"] for row in OPERATION_CATALOG)
ALLOWED_STATUSES = frozenset({"COMPLETED", "DELAYED", "IN_PROGRESS"})

FLIGHT_RE = re.compile(r"^[A-Z0-9]{2}[0-9]{2,4}$")
STAND_RE = re.compile(r"^S[0-9]{2}$")
IATA_RE = re.compile(r"^[A-Z]{3}$")


def classify_delay_bucket(delay_minutes: int) -> str:
    """Group delay minutes into ordered operational bands for Power BI visuals."""
    if delay_minutes <= 0:
        return "On Time (<=0 min)"
    if delay_minutes < 15:
        return "Minor (1-14 min)"
    if delay_minutes < 30:
        return "Moderate (15-29 min)"
    return "Severe (30+ min)"


def get_spark_event_schema():
    """Return the explicit PySpark StructType for incoming ground-ops events."""
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("event_id", StringType(), nullable=False),
            StructField("event_timestamp", TimestampType(), nullable=False),
            StructField("flight_number", StringType(), nullable=False),
            StructField("airline_code", StringType(), nullable=False),
            StructField("aircraft_type", StringType(), nullable=False),
            StructField("origin_iata", StringType(), nullable=False),
            StructField("destination_iata", StringType(), nullable=False),
            StructField("stand_id", StringType(), nullable=False),
            StructField("terminal", StringType(), nullable=False),
            StructField("operation_type", StringType(), nullable=False),
            StructField("scheduled_start", TimestampType(), nullable=False),
            StructField("actual_start", TimestampType(), nullable=False),
            StructField("scheduled_end", TimestampType(), nullable=False),
            StructField("actual_end", TimestampType(), nullable=False),
            StructField("delay_minutes", IntegerType(), nullable=False),
            StructField("resource_units_assigned", IntegerType(), nullable=False),
            StructField("resource_units_capacity", IntegerType(), nullable=False),
            StructField("event_status", StringType(), nullable=False),
        ]
    )


def _is_iso_timestamp(value: Any) -> bool:
    if not isinstance(value, str) or not value:
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def validate_event_record(record: dict[str, Any]) -> tuple[bool, list[str]]:
    """Validate a decoded event dict against the explicit contract rules."""
    errors: list[str] = []

    if not isinstance(record, dict):
        return False, ["record_not_object"]

    missing = [f for f in REQUIRED_FIELDS if f not in record or record[f] is None]
    if missing:
        errors.append(f"missing_fields:{','.join(missing)}")
        return False, errors

    if not isinstance(record["event_id"], str) or len(record["event_id"]) < 4:
        errors.append("invalid_event_id")
    if not isinstance(record["flight_number"], str) or not FLIGHT_RE.match(record["flight_number"]):
        errors.append("invalid_flight_number")
    if not isinstance(record["stand_id"], str) or not STAND_RE.match(record["stand_id"]):
        errors.append("invalid_stand_id")
    if record["terminal"] not in ALLOWED_TERMINALS:
        errors.append("invalid_terminal")
    if record["operation_type"] not in ALLOWED_OPERATIONS:
        errors.append("invalid_operation_type")
    if record["event_status"] not in ALLOWED_STATUSES:
        errors.append("invalid_event_status")

    for iata_key in ("origin_iata", "destination_iata"):
        val = record[iata_key]
        if not isinstance(val, str) or not IATA_RE.match(val):
            errors.append(f"invalid_{iata_key}")

    for ts_key in (
        "event_timestamp",
        "scheduled_start",
        "actual_start",
        "scheduled_end",
        "actual_end",
    ):
        if not _is_iso_timestamp(record[ts_key]):
            errors.append(f"invalid_{ts_key}")

    delay = record["delay_minutes"]
    if isinstance(delay, bool) or not isinstance(delay, int) or not (-30 <= delay <= 720):
        errors.append("invalid_delay_minutes")

    assigned = record["resource_units_assigned"]
    capacity = record["resource_units_capacity"]
    if (
        isinstance(assigned, bool)
        or isinstance(capacity, bool)
        or not isinstance(assigned, int)
        or not isinstance(capacity, int)
        or capacity <= 0
        or assigned < 1
        or assigned > capacity
    ):
        errors.append("invalid_resource_units")

    return len(errors) == 0, errors
