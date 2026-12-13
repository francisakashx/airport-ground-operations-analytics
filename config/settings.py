"""Environment-backed configuration for the Airport Ground Operations pipeline."""

from dataclasses import dataclass
import os
from pathlib import Path

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class PipelineConfig:
    mode: str = os.getenv("PIPELINE_MODE", "local")
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "airport.ground.operations")
    kafka_consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "ground-ops-etl")
    aws_region: str = os.getenv("AWS_REGION", "ap-south-1")
    s3_bucket: str = os.getenv("S3_BUCKET", "airport-ground-ops-lake")
    s3_raw_prefix: str = os.getenv("S3_RAW_PREFIX", "raw/ground_events")
    s3_curated_prefix: str = os.getenv("S3_CURATED_PREFIX", "curated/ground_ops")
    s3_powerbi_prefix: str = os.getenv("S3_POWERBI_PREFIX", "powerbi/exports")
    s3_endpoint_url: str | None = os.getenv("S3_ENDPOINT_URL") or None
    spark_app_name: str = os.getenv("SPARK_APP_NAME", "AirportGroundOpsETL")
    spark_master: str = os.getenv("SPARK_MASTER", "local[*]")
    raw_dir: Path = PROJECT_ROOT / "data" / "raw"
    quarantine_dir: Path = PROJECT_ROOT / "data" / "quarantine"
    curated_dir: Path = PROJECT_ROOT / "data" / "curated"
    powerbi_dir: Path = PROJECT_ROOT / "data" / "powerbi"
    local_s3_dir: Path = PROJECT_ROOT / "data" / "local_s3"
