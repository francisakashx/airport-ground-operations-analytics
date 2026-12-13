# Power BI Dashboard Blueprint (All Ground Operations)

## 1. Tables Exported in `data/powerbi/`
Import all eight CSV files (or load them from `s3://<bucket>/powerbi/exports/`):

- `fact_ground_operations.csv` — Primary event-grain table containing every valid ground operation (`event_id`, `flight_number`, `airline_code`, `aircraft_type`, `origin_iata`, `destination_iata`, `route`, `stand_id`, `terminal`, `operation_type`, `scheduled_start`, `actual_start`, `scheduled_end`, `actual_end`, `scheduled_duration_min`, `turnaround_duration_min`, `duration_variance_min`, `delay_minutes`, `delay_bucket`, `resource_units_assigned`, `resource_units_capacity`, `resource_utilization_pct`, `event_status`, `is_delayed`, `event_date`, `scheduled_hour`).
- `dim_operations.csv` — Ordered catalog of all five operation types (`BAGGAGE_HANDLING`, `REFUELING`, `CATERING`, `CLEANING`, `PUSHBACK`), planned durations, and unit capacities.
- `dim_stands.csv` — Airport stand lookup (`S01` to `S08`) mapped to terminals (`T1`, `T2`).
- `agg_operation_type_summary.csv` — Pre-aggregated status counts, delay averages, duration variance, and utilization per operation type.
- `fact_flight_delays.csv` — Flight- and stand-level delay totals and operation minutes.
- `agg_stand_utilization.csv` — Stand and terminal utilization rollups.
- `agg_airline_summary.csv` — Airline-level flight volume, on-time rate, and resource utilization.
- `audit_quarantined_events.csv` — Malformed events rejected by schema validation (`quarantine_id`, `raw_event_id`, `error_reason`, `raw_payload`).

## 2. Star-Schema Relationships
- `dim_operations[operation_type]` (1) -> `fact_ground_operations[operation_type]` (*) — single direction. Sort `dim_operations[operation_label]` by `standard_sequence` so tasks appear in turnaround order (`Baggage Handling` -> `Refueling` -> `Catering` -> `Cabin Cleaning` -> `Pushback & Towing`).
- `dim_stands[stand_id]` (1) -> `fact_ground_operations[stand_id]` (*) — single direction.
- `agg_airline_summary[airline_code]` (1) -> `fact_ground_operations[airline_code]` (*) — single direction.
- Keep `audit_quarantined_events` standalone so slicers on valid flights never hide rejected records.

## 3. Theme & Measures
1. In Power BI Desktop, go to **View -> Themes -> Browse for themes** and load `powerbi/ground_ops_theme.json`.
2. Create a `_Measures` table and add every measure from `powerbi/dax_measures.dax`.

## 4. Four-Page Report Layout (Every Operation Visible)
Sync slicers for `terminal`, `stand_id`, `operation_label`, `airline_code`, `event_status`, and `delay_bucket` across Pages 1 to 3:

1. **Operations Overview**: Top KPI cards (`Total Ground Operations`, `Total Flights`, `Completed Operations`, `Delayed Operations`, `In-Progress Operations`, `Weighted Resource Utilization %`), stacked bar chart of operation counts by `operation_label` and `event_status`, and hourly volume line chart by `scheduled_hour`.
2. **Operation-by-Operation Performance**: Clustered bar chart comparing `Average Scheduled Duration (Min)` vs. `Average Actual Duration (Min)` across all five operations, matrix of `operation_label` x `terminal` showing `Average Delay (Min)`, `Max Delay (Min)`, and `Weighted Resource Utilization %`, plus delay-band breakdown (`delay_bucket`).
3. **Stand & Flight Event Explorer**: Heatmap matrix of `stand_id` x `operation_label` colored by `Average Delay (Min)`, paired with a full row-level operations table (`event_id`, `flight_number`, `route`, `stand_id`, `operation_label`, `scheduled_start`, `actual_start`, `scheduled_end`, `actual_end`, `delay_minutes`, `resource_units_assigned`, `resource_units_capacity`, `event_status`).
4. **Data Quality & Quarantine Audit**: KPI cards for `Quarantined Events` and `Schema Rejection Rate %`, bar chart of counts by `error_reason`, and full inspection table of `audit_quarantined_events`.
