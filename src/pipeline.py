"""CLI entrypoint orchestrating event generation, Kafka streaming, S3 sync, and ETL."""

import argparse
import json

from config.settings import PipelineConfig
from src.processing.local_etl import run_local_etl
from src.processing.spark_etl import run_spark_etl
from src.producer.event_generator import (
    consume_from_kafka_to_jsonl,
    generate_ground_events,
    publish_to_kafka,
    write_events_jsonl,
)
from src.storage.s3_sync import S3LakeSync


def run_pipeline(mode: str, num_flights: int, seed: int) -> dict[str, object]:
    cfg = PipelineConfig(mode=mode)
    raw_batch = cfg.raw_dir / "ground_ops_events.jsonl"
    events = generate_ground_events(num_flights=num_flights, seed=seed)

    if mode == "distributed":
        publish_to_kafka(events, cfg.kafka_bootstrap_servers, cfg.kafka_topic)
        consume_from_kafka_to_jsonl(
            cfg.kafka_bootstrap_servers,
            cfg.kafka_topic,
            cfg.kafka_consumer_group,
            raw_batch,
        )
        lake = S3LakeSync(
            bucket=cfg.s3_bucket,
            region=cfg.aws_region,
            endpoint_url=cfg.s3_endpoint_url,
            local_mirror_dir=cfg.local_s3_dir,
        )
        lake.ensure_bucket()
        lake.sync_directory(cfg.raw_dir, cfg.s3_raw_prefix, use_s3=True)
        metrics = run_spark_etl(
            raw_input_path=raw_batch,
            curated_output_dir=cfg.curated_dir,
            quarantine_output_dir=cfg.quarantine_dir,
            powerbi_output_dir=cfg.powerbi_dir,
            app_name=cfg.spark_app_name,
            master=cfg.spark_master,
        )
        lake.sync_directory(cfg.curated_dir, cfg.s3_curated_prefix, use_s3=True)
        lake.sync_directory(cfg.powerbi_dir, cfg.s3_powerbi_prefix, use_s3=True)
        return {"mode": mode, **metrics}

    write_events_jsonl(events, raw_batch)
    lake = S3LakeSync(
        bucket=cfg.s3_bucket,
        region=cfg.aws_region,
        local_mirror_dir=cfg.local_s3_dir,
    )
    lake.sync_directory(cfg.raw_dir, cfg.s3_raw_prefix, use_s3=False)
    metrics = run_local_etl(
        raw_input_path=raw_batch,
        curated_output_dir=cfg.curated_dir,
        quarantine_output_dir=cfg.quarantine_dir,
        powerbi_output_dir=cfg.powerbi_dir,
    )
    lake.sync_directory(cfg.curated_dir, cfg.s3_curated_prefix, use_s3=False)
    lake.sync_directory(cfg.powerbi_dir, cfg.s3_powerbi_prefix, use_s3=False)
    return {"mode": mode, **metrics}


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Airport Ground Operations Analytics ETL pipeline."
    )
    parser.add_argument(
        "--mode",
        choices=("local", "distributed"),
        default="local",
        help="Use 'local' for zero-cluster replay or 'distributed' for Kafka + S3 (boto3) + Spark.",
    )
    parser.add_argument("--flights", type=int, default=36, help="Number of flights to simulate.")
    parser.add_argument("--seed", type=int, default=2026, help="Deterministic RNG seed.")
    args = parser.parse_args()

    result = run_pipeline(mode=args.mode, num_flights=args.flights, seed=args.seed)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
