# Airport Ground Operations Analytics: Distributed Data Pipeline

End-to-end ETL pipeline built originally as part of a six-member collaborative engineering project to simulate, stream, validate, and expose every airport turnaround operation for Power BI reporting.

## Architecture

```mermaid
flowchart LR
    Gen["Python Event Generator"] --> Kafka["Apache Kafka (Topic: airport.ground.operations)"]
    Kafka --> Raw["Raw JSONL Landing Zone"]
    Raw --> S3Raw["Amazon S3 via boto3 (Raw Prefix)"]
    S3Raw --> Spark["Apache Spark ETL (Explicit StructType)"]
    Spark --> Valid["Curated Parquet"]
    Spark --> Quarantine["Quarantine Audit Log"]
    Valid --> Gold["Operation Fact, Dimensions & Rollups"]
    Quarantine --> Gold
    Gold --> S3Gold["Amazon S3 via boto3 (Power BI Prefix)"]
    S3Gold --> PBI["4-Page Power BI Dashboard"]
```


## 📊 Power BI Dashboard

### 1. Operations Overview
![Operations Overview](docs/screenshots/01_operations_overview.png)

### 2. Operation Performance
![Operation Performance](docs/screenshots/02_operation_by_operation.png)

### 3. Stand & Flight Event Explorer
![Stand & Flight Explorer](docs/screenshots/03_stand_flight_explorer.png)

### 4. Data Quality & Quarantine Audit
![Data Quality Audit](docs/screenshots/04_data_quality_quarantine.png)

### 5. Quarantine Record Details
![Quarantine Record Details](docs/screenshots/05_quarantine_record_details.png)


## Key Capabilities
- **Event generation & Kafka streaming (`src/producer/event_generator.py`)**: Generates turnaround events across all five operations (`BAGGAGE_HANDLING`, `REFUELING`, `CATERING`, `CLEANING`, `PUSHBACK`) and all three statuses (`COMPLETED`, `DELAYED`, `IN_PROGRESS`), publishing JSON messages keyed by `stand_id` to Apache Kafka.
- **Amazon S3 synchronization (`src/storage/s3_sync.py`)**: Uses `boto3` to upload raw, curated Parquet, and Power BI export layers to AWS S3 or a local LocalStack S3 endpoint (with an offline directory mirror in `local` mode).
- **Explicit schema validation (`src/schemas/event_schema.py`, `src/schemas/ground_ops_event.schema.json`)**: Defines an 18-field PySpark `StructType` and matching validation rules that deduplicate by `event_id` and record malformed events in `audit_quarantined_events.csv`.
- **Full operation-level Power BI exports (`data/powerbi/`, `powerbi/`)**: Exports every individual ground operation (`fact_ground_operations.csv`), operation-type/stand/flight/airline rollups, reference dimensions (`dim_operations.csv`, `dim_stands.csv`), quarantine audit records, DAX measures (`powerbi/dax_measures.dax`), a custom theme (`powerbi/ground_ops_theme.json`), and a four-page dashboard guide (`powerbi/dashboard_guide.md`).

## Quickstart (Local Mode — Zero External Services)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Run unit tests
pytest -v

# Execute the end-to-end pipeline locally
python3 -m src.pipeline --mode local --flights 36 --seed 2026
```

## Distributed Mode (Apache Kafka + LocalStack S3 + Apache Spark)

```bash
cp .env.example .env
docker compose up -d
python3 -m src.pipeline --mode distributed --flights 36 --seed 2026
```

To target an AWS S3 bucket instead of LocalStack, clear `S3_ENDPOINT_URL` in `.env`, set `S3_BUCKET` and `AWS_REGION`, and configure standard AWS IAM credentials (`aws configure` or environment variables).
