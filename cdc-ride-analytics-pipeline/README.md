# Ride Analytics: AWS Migration, CDC, AI Assistant, and Reporting

A ride-sharing business moves its PostgreSQL data into an AWS analytics lake, keeps it updated with change data capture, and lets users explore it through Telegram and QuickSight.

**[Follow the manual execution guide](README_EXECUTION_GUIDE.md)** to create the AWS resources, configure DMS, build the n8n workflow, and create the dashboard yourself. The repository keeps the essentials: a historical/live data generator, source schema, Spark processing, Lambda API, n8n JavaScript/prompt assets, and the two guides.

## Architecture

![White-background sketch of the AWS migration and analytics architecture](docs/images/architecture.png)

The two S3 Gold drawings represent the same datasets. The diagrams use built-in ImageGen; their [prompts are recorded here](docs/images/imagegen-prompts.txt).

| Component | Responsibility |
|---|---|
| Data generator | One Python script loads history or continuously commits inserts, updates, and deletes to PostgreSQL. |
| RDS PostgreSQL | Host the `rides` database and a separate `n8n_memory` database. |
| AWS DMS | Perform the initial full load and continuously capture later source changes. |
| S3 Bronze | Retain the full-load and CDC Parquet files. |
| Step Functions | Start one EMR job and wait for its result. |
| EMR Serverless | Select files, reconstruct current rows, validate, build Silver/Gold, and publish the completed snapshot. |
| Glue Data Catalog + Athena | Describe and query the analytical tables. |
| Analytics Lambda API | Serve three authenticated endpoints using predefined SQL. |
| n8n AI Agent + Google Gemini Chat Model | Select the appropriate analytics tool and respond to Telegram messages using a Gemini model with function calling. |
| Postgres Chat Memory | Keep follow-up context scoped to the Telegram chat and user. |
| QuickSight, optional | Report on the published snapshot through a manually created SPICE dataset and dashboard. |
| Secrets Manager + logs | Store the API key and support troubleshooting. |

RDS and DMS reuse the existing default VPC and two existing default subnets. EMR uses its service-managed network; Lambda keeps its default networking. The execution guide gives each network selection and security-group rule in the service setup step that needs it, with [suggested resource names](README_EXECUTION_GUIDE.md#11-suggested-resource-names). Cleanup preserves the existing default network.

DMS captures changes continuously while its task is running. **Analytics refreshes when you start the Step Functions workflow.** QuickSight SPICE needs a separate refresh afterward. Resource setup and analytics refreshes remain manual. The data generator supplies the ongoing source activity; no analytics refresh schedule is configured.

## Data model

![White-background sketch of the source and analytics data model](docs/images/data-model.png)

The diagram shows representative fields. Exact source definitions are in [schema.sql](source_db/schema.sql); the Spark column contracts are in [table_specs.py](spark/jobs/table_specs.py). Matching Athena table-creation SQL is included in the execution guide.

| Dataset | Grain / key | Content |
|---|---|---|
| `ride_demo.drivers` | One row per `driver_id` | Name, city, vehicle, rating, active status, registration/update times. |
| `ride_demo.passengers` | One row per `passenger_id` | Synthetic name, city, registration/update times. |
| `ride_demo.rides` | One row per `ride_id` | Driver/passenger keys, pickup/dropoff, coordinates, fares, tips, surge, status. |
| Silver tables | One current row per source primary key per snapshot | Typed records, CDC traceability, and derived measures; deletes applied. |
| `fact_rides` | One row per ride per snapshot | All statuses, date/hour, duration, distance, driver city and vehicle type. |
| `dim_drivers`, `dim_passengers` | One row per entity per snapshot | Current dimension values. |
| `agg_daily_rides` | One row per UTC pickup date per snapshot | Counts, revenue, tips, averages, completion rate. |
| `agg_driver_performance` | One row per driver per snapshot | Trips, earnings, tips, averages, including zero-trip drivers. |
| `agg_demand_patterns` | One row per pickup date/hour per snapshot | Ride counts, completed rides, revenue. |
| `pipeline_status` | One current publication record | Snapshot ID, publication time, input cutoff, available dates, currency. |

PostgreSQL enforces primary/foreign keys. Spark validates logical relationships before publishing the lake tables. Dimensions contain current values, not SCD Type 2 history: historical rides use the driver's current city and vehicle type. Chat memory is outside the business data model and DMS selection.

## How processing works

1. Run `python scripts/generate_data.py historical` before starting DMS. After the baseline is verified, run its `live` mode to produce ongoing source changes.
2. DMS writes `LOAD*.parquet` files, then CDC files, under `bronze/ride_demo/<table>/`.
3. Manually verify that full load is complete for all three tables before running analytics. There is no automated DMS readiness check.
4. Step Functions submits one EMR job. It freezes a file list, excluding files younger than 30 seconds. EMR permits one running job at a time.
5. Spark treats full-load rows as inserts with sequence zero, including full-load files without a `dms_change_seq` column. CDC files must contain a valid `dms_change_seq`; Spark orders them by this value, takes the latest event per primary key, and removes deleted rows. Conflicting events at the same sequence fail processing.
6. All critical quality checks must pass. Spark writes a new immutable Silver/Gold snapshot and registers its six Gold partitions in Glue.
7. Spark updates `metadata/current/latest.json` only after outputs and partitions are ready. API/reporting queries select this published snapshot.

A repeat run produces the same business totals with a different snapshot ID. **Always filter `snapshot_id` or join `pipeline_status`**; combining every retained snapshot double-counts data.

This workshop replays the complete retained Bronze history on each run, capped at 10,000 files / 2 GiB. Keep that history, keep the schema fixed, and do not reload DMS into the same Bronze prefix. A new migration generation should use a fresh empty bucket.

DMS files arrive asynchronously across tables. The file cutoff is not a source-wide transaction watermark. For comparison with PostgreSQL, stop making changes, let CDC catch up, run the pipeline, and compare the SQL totals shown in the guide. Temporary reference inconsistencies fail validation and can be retried.

## Metrics and tools

Reporting dates/timestamps are **UTC** and money is **USD**. Ride counts include all statuses. Revenue and tips include only completed rides. Fare already includes any applied surge. Completion rate is completed rides / all rides × 100; average fare is revenue / completed rides. A zero-trip driver's completion rate is null. Missing data is not proof of zero activity. Distance is straight-line great-circle distance, not a road route.

| n8n tool | API endpoint | Inputs |
|---|---|---|
| `get_daily_ride_metrics` | `GET /api/rides/daily` | `date` |
| `get_revenue_summary` | `GET /api/revenue/summary` | `start_date`, `end_date`; inclusive, maximum 366 days |
| `get_driver_performance` | `GET /api/drivers/{driver_id}` | Exact driver ID; performance across the published dataset |

Each analytics route requires `X-API-Key` and returns publication metadata with its metrics. The public `/api/health` route only checks handler availability. The agent supplies parameters through n8n's `$fromAI()` and reads current metrics from tools; memory only resolves conversation context. It cannot submit SQL or modify source data.

The [Gemini setup steps](README_EXECUTION_GUIDE.md#103-add-the-agent-and-gemini-model) use your own Google AI Studio API key with an eligible Free Tier model/project. Model usage is subject to Google's quota and pricing; AWS and n8n costs are separate.

The guide includes every n8n node, credential, and expression. Copyable node code and the agent prompt live in [n8n_assets](n8n_assets/configure_message.js). It also includes the QuickSight SQL and field assignments for six visuals: total rides, completed-ride revenue, revenue by date, revenue by driver, status mix, and demand by driver city.

## Essential runnable pieces

After creating the source database/schema and setting the connection variables in guide section 3.2:

```bash
python scripts/generate_data.py historical --start-date 2026-10-01 --days 14 --rides-per-day 10
python scripts/generate_data.py live --interval-seconds 10 --rides-per-batch 3
```

Run the historical command once, before DMS starts. Run the live command after the first migration/snapshot is verified; Ctrl-C stops it. A short demonstration uses `live --batches 1 --rides-per-batch 1`. The generator requires only `scripts/requirements.txt`, prompts for the database password, and writes PostgreSQL transactions. DMS moves those changes to S3. The execution guide gives the installation, connection setup, expected counts, and refresh sequence.

## Repository contents

```text
README.md                       Architecture, model, processing, and metrics
README_EXECUTION_GUIDE.md        Manual setup, generator commands, n8n, reporting, cleanup
scripts/generate_data.py        One data producer: historical and live modes
scripts/requirements.txt        PostgreSQL client dependency
source_db/schema.sql            Three operational tables and replication identity
spark/jobs/process_dms.py        EMR entrypoint: process and publish one snapshot
spark/jobs/bronze_to_silver.py   Full-load/CDC replay and ride enrichment
spark/jobs/data_quality.py      Runtime data-quality checks
spark/jobs/silver_to_gold.py    Facts, dimensions, and aggregates
spark/jobs/snapshot_io.py       File selection and snapshot publication
spark/jobs/table_specs.py       Column contracts
lambda_api/main.py              Read-only analytics API
n8n_assets/configure_message.js Allowlist and normalize a Telegram message
n8n_assets/prepare_reply.js     Format and split the Telegram reply
n8n_assets/agent_system_prompt.txt  Copyable agent instructions
spark/**/__init__.py            Python package markers for the Spark archive
docs/images/                    Architecture/model diagrams and ImageGen prompts
```

The one data-generation script and copyable n8n assets support the demonstration. AWS provisioning, DMS setup, n8n wiring, and QuickSight creation stay in the guide. CloudFormation, deployment helpers, reconciliation scripts, and unit-test scaffolding are excluded.

## Verification and scope

The data generator passed a smoke run against an isolated local PostgreSQL database: 140 historical rides / USD 2520 revenue, repeat historical load refused, a first live batch producing USD 2575, additional batches with unique IDs, and clean Ctrl-C termination. The n8n JavaScript assets parse and match the guide. No unit-test suite was added.

Local Spark smoke runs have covered full load, CDC inserts/updates/deletes, duplicate replay, zero-trip drivers, all six output schemas, partition registration, repeated processing, and preservation of the previous snapshot on an incomplete publication. The Parquet reader also supports full-load files without an operation column. Guide snippets and source syntax are checked locally; AWS provisioning, live replication, n8n credentials/model calls, and QuickSight visuals still require verification in your accounts.

This is a small synthetic-data teaching project, demonstrating database-to-lake migration rather than application cutover. RDS, DMS, storage, compute, model calls, and account subscriptions may incur charges. The guide ends with manual cleanup. Production scale, private networking, incremental table merges, and finer-grained access control are future extensions.
