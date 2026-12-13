"""Airport ground-operations event generator with Apache Kafka publishing support."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
from typing import Any

from src.schemas.event_schema import OPERATION_CATALOG, STAND_CATALOG

AIRLINES: tuple[tuple[str, str, str], ...] = (
    ("6E", "A320neo", "BLR"),
    ("AI", "A321neo", "DEL"),
    ("IX", "B737-800", "MAA"),
    ("QP", "B737-MAX8", "BOM"),
    ("SG", "Q400", "IXM"),
)

DESTINATIONS: tuple[str, ...] = ("BLR", "DEL", "MAA", "BOM", "HYD", "COK", "IXM")
STANDS: tuple[tuple[str, str], ...] = tuple((s["stand_id"], s["terminal"]) for s in STAND_CATALOG)
START_OFFSETS: dict[str, int] = {
    "BAGGAGE_HANDLING": 0,
    "REFUELING": 5,
    "CATERING": 8,
    "CLEANING": 10,
    "PUSHBACK": 35,
}
TURNAROUND_TASKS: tuple[tuple[str, int, int, int], ...] = tuple(
    (
        op["operation_type"],
        START_OFFSETS[op["operation_type"]],
        int(op["planned_duration_min"]),
        int(op["unit_capacity"]),
    )
    for op in OPERATION_CATALOG
)


def generate_ground_events(
    num_flights: int = 36,
    seed: int = 2026,
    base_time: datetime | None = None,
    include_malformed: int = 3,
) -> list[dict[str, Any]]:
    """Generate deterministic turnaround events across airport stands, flights, and tasks."""
    rng = random.Random(seed)
    anchor = base_time or datetime(2026, 12, 12, 4, 0, 0, tzinfo=timezone.utc)
    events: list[dict[str, Any]] = []
    event_seq = 1

    for flight_idx in range(num_flights):
        airline_code, aircraft_type, default_origin = rng.choice(AIRLINES)
        flight_num = f"{airline_code}{100 + flight_idx * 7}"
        dest = rng.choice([code for code in DESTINATIONS if code != default_origin])
        stand_id, terminal = rng.choice(STANDS)
        arrival_offset = flight_idx * 20 + rng.randint(0, 12)
        flight_base = anchor + timedelta(minutes=arrival_offset)
        base_delay = rng.choices([0, 4, 9, 16, 28, 42], weights=[30, 22, 18, 15, 10, 5])[0]
        is_active_wave = flight_idx >= max(1, num_flights - 3)

        for op_type, start_offset, duration_min, capacity in TURNAROUND_TASKS:
            op_jitter = rng.randint(0, 6) if base_delay > 0 else rng.choice([0, 0, 2, 5])
            delay_min = base_delay + op_jitter
            sched_start = flight_base + timedelta(minutes=start_offset)
            sched_end = sched_start + timedelta(minutes=duration_min)
            act_start = sched_start + timedelta(minutes=delay_min)
            act_end = sched_end + timedelta(minutes=delay_min + rng.randint(0, 4))
            assigned = rng.randint(max(1, capacity - 1), capacity)

            if is_active_wave and op_type in {"CLEANING", "PUSHBACK"}:
                status = "IN_PROGRESS"
            elif delay_min >= 15:
                status = "DELAYED"
            else:
                status = "COMPLETED"

            events.append(
                {
                    "event_id": f"EVT-{event_seq:05d}",
                    "event_timestamp": act_end.isoformat(),
                    "flight_number": flight_num,
                    "airline_code": airline_code,
                    "aircraft_type": aircraft_type,
                    "origin_iata": default_origin,
                    "destination_iata": dest,
                    "stand_id": stand_id,
                    "terminal": terminal,
                    "operation_type": op_type,
                    "scheduled_start": sched_start.isoformat(),
                    "actual_start": act_start.isoformat(),
                    "scheduled_end": sched_end.isoformat(),
                    "actual_end": act_end.isoformat(),
                    "delay_minutes": delay_min,
                    "resource_units_assigned": assigned,
                    "resource_units_capacity": capacity,
                    "event_status": status,
                }
            )
            event_seq += 1

    # Inject controlled malformed events to verify schema validation & quarantine
    for bad_idx in range(include_malformed):
        events.append(
            {
                "event_id": f"BAD-{bad_idx + 1:03d}",
                "event_timestamp": "not-a-timestamp",
                "flight_number": "INVALID",
                "airline_code": "XX",
                "aircraft_type": "A320neo",
                "origin_iata": "BLR",
                "destination_iata": "MAA",
                "stand_id": "GATE99",
                "terminal": "T9",
                "operation_type": "UNKNOWN_OP",
                "scheduled_start": anchor.isoformat(),
                "actual_start": anchor.isoformat(),
                "scheduled_end": anchor.isoformat(),
                "actual_end": anchor.isoformat(),
                "delay_minutes": 999,
                "resource_units_assigned": 9,
                "resource_units_capacity": 2,
                "event_status": "BROKEN",
            }
        )

    return events


def write_events_jsonl(events: list[dict[str, Any]], output_path: Path) -> Path:
    """Persist generated events as newline-delimited JSON."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as handle:
        for row in events:
            handle.write(json.dumps(row) + "\n")
    return output_path


def publish_to_kafka(
    events: list[dict[str, Any]],
    bootstrap_servers: str,
    topic: str,
) -> int:
    """Publish JSON-encoded ground-ops events keyed by stand_id to Apache Kafka."""
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )
    try:
        for event in events:
            key = str(event.get("stand_id", "UNKNOWN"))
            producer.send(topic, key=key, value=event)
        producer.flush()
    finally:
        producer.close()
    return len(events)


def consume_from_kafka_to_jsonl(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    output_path: Path,
    timeout_ms: int = 5000,
) -> Path:
    """Drain available messages from Kafka topic into a raw JSONL staging batch."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers.split(","),
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=timeout_ms,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    rows: list[dict[str, Any]] = []
    try:
        for message in consumer:
            if isinstance(message.value, dict):
                rows.append(message.value)
    finally:
        consumer.close()
    return write_events_jsonl(rows, output_path)
