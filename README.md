# Tartu Bus Delays — Data Engineering Project

**Group 18** — Data Architecture & Modeling

## Demo queries

### 1. What percentage of observed arrivals are on time (up to 1 minute late), moderately delayed (2–5 minutes late), or severely delayed (6+ minutes late)?

```sql
WITH totals AS (
    SELECT
        SUM(total_arrivals) AS grand_total,
        SUM(total_arrivals * on_time_pct) AS on_time_weighted,
        SUM(total_arrivals * moderate_delay_pct) AS moderate_weighted,
        SUM(total_arrivals * severe_delay_pct) AS severe_weighted
    FROM gold.stop_arrival_stats
)
SELECT 'on_time' AS delay_severity,
       ROUND(on_time_weighted / grand_total, 2) AS percentage
FROM totals
UNION ALL
SELECT 'moderate',
       ROUND(moderate_weighted / grand_total, 2)
FROM totals
UNION ALL
SELECT 'severe',
       ROUND(severe_weighted / grand_total, 2)
FROM totals
ORDER BY percentage DESC;
```

### 2. Which bus lines have the highest proportion of delays?

```sql
SELECT
    line_no,
    SUM(total_arrivals) AS total_arrivals,
    ROUND(
        SUM(total_arrivals * (100.0 - on_time_pct)) / SUM(total_arrivals),
        2
    ) AS delay_percentage
FROM gold.stop_arrival_stats
GROUP BY line_no
HAVING SUM(total_arrivals) > 10
ORDER BY delay_percentage DESC;
```

### 3. Which bus stops have the highest proportion of delays?

```sql
SELECT
    stop_name,
    SUM(total_arrivals) AS total_arrivals,
    ROUND(
        SUM(total_arrivals * (100.0 - on_time_pct)) / SUM(total_arrivals),
        2
    ) AS delay_percentage
FROM gold.stop_arrival_stats
GROUP BY stop_name
ORDER BY delay_percentage DESC
LIMIT 20;
```

### 4. At what time of day and on which day of the week are delays most frequent?

```sql
SELECT
    CASE EXTRACT(ISODOW FROM s.date)::integer
        WHEN 1 THEN 'Monday'
        WHEN 2 THEN 'Tuesday'
        WHEN 3 THEN 'Wednesday'
        WHEN 4 THEN 'Thursday'
        WHEN 5 THEN 'Friday'
        WHEN 6 THEN 'Saturday'
        WHEN 7 THEN 'Sunday'
    END AS day_of_week,
    s.hour_of_day,
    s.line_no,
    s.stop_name,
    SUM(s.total_arrivals) AS total_arrivals,
    ROUND(
        SUM(s.total_arrivals * (100.0 - s.on_time_pct))
            / NULLIF(SUM(s.total_arrivals), 0),
        2
    ) AS delay_percentage
FROM gold.stop_arrival_stats s
GROUP BY
    CASE EXTRACT(ISODOW FROM s.date)::integer
        WHEN 1 THEN 'Monday'
        WHEN 2 THEN 'Tuesday'
        WHEN 3 THEN 'Wednesday'
        WHEN 4 THEN 'Thursday'
        WHEN 5 THEN 'Friday'
        WHEN 6 THEN 'Saturday'
        WHEN 7 THEN 'Sunday'
    END,
    s.hour_of_day,
    s.line_no,
    s.stop_name
HAVING SUM(s.total_arrivals) > 0
ORDER BY delay_percentage DESC
LIMIT 20;
```

### 5. How does the reliability of the service change over time? (monthly trend)

```sql
SELECT
    EXTRACT(YEAR FROM date) AS year,
    EXTRACT(MONTH FROM date) AS month,
    SUM(total_arrivals) AS total_arrivals,
    ROUND(
        SUM(total_arrivals * avg_delay_minutes) / SUM(total_arrivals),
        2
    ) AS avg_delay_minutes,
    ROUND(
        SUM(total_arrivals * on_time_pct) / SUM(total_arrivals),
        2
    ) AS on_time_pct,
    ROUND(
        SUM(total_arrivals * moderate_delay_pct) / SUM(total_arrivals),
        2
    ) AS moderate_delay_pct,
    ROUND(
        SUM(total_arrivals * severe_delay_pct) / SUM(total_arrivals),
        2
    ) AS severe_delay_pct
FROM gold.stop_arrival_stats
GROUP BY EXTRACT(YEAR FROM date), EXTRACT(MONTH FROM date)
ORDER BY year, month;
```

## Data dictionary

The Gold layer contains the published star schema and its dashboard aggregate.

### `gold.dim_date`

One row per calendar date represented in the GTFS service data or observed
arrival data.

| Column | Meaning |
|---|---|
| `date_key` | Integer surrogate key in `YYYYMMDD` format. |
| `date_day` | Actual calendar date. |
| `year` | Calendar year. |
| `quarter` | Calendar quarter, from 1 to 4. |
| `month` | Calendar month, from 1 to 12. |
| `day_of_month` | Day number within the month, from 1 to 31. |
| `day_of_week` | ISO day of week: 1 (Monday) through 7 (Sunday). |
| `is_weekday` | `true` from Monday through Friday; `false` on Saturday and Sunday. |

### `gold.dim_stop`

One row per stop and GTFS feed version. The snapshot history preserves changes
to stop attributes.

| Column | Meaning |
|---|---|
| `stop_key` | Unique snapshot surrogate key for a stop version. |
| `stop_id` | GTFS stop identifier. |
| `stop_name` | Stop name. |
| `stop_lat` | Stop latitude. |
| `stop_lon` | Stop longitude. |
| `stop_area` | Area or zone associated with the stop, when provided. |
| `authority` | Transport authority associated with the stop, when provided. |
| `file_version` | GTFS feed version from which this stop record came. |
| `valid_from` | Start of the snapshot validity period. |
| `valid_to` | End of the snapshot validity period; `null` for the latest row. |
| `is_current` | `true` when this is the latest snapshot record for the stop. |

### `gold.dim_trip`

One row per trip and GTFS feed version. The snapshot history preserves changes
to trip and route attributes.

| Column | Meaning |
|---|---|
| `trip_key` | Unique snapshot surrogate key for a trip version. |
| `trip_id` | GTFS trip identifier. |
| `route_id` | GTFS route identifier. |
| `route_short_name` | Short public route name or line number. |
| `route_long_name` | Long public route name. |
| `service_id` | GTFS service calendar identifier. |
| `direction_id` | GTFS trip direction, normally `0` or `1`. |
| `trip_headsign` | Destination or headsign shown for the trip. |
| `file_version` | GTFS feed version from which this trip record came. |
| `valid_from` | Start of the snapshot validity period. |
| `valid_to` | End of the snapshot validity period; `null` for the latest row. |
| `is_current` | `true` when this is the latest snapshot record for the trip. |

### `gold.fact_stop_arrival`

One row per observed stop arrival (`arrival_id`). It links arrival events to
the date, stop, and trip dimensions and is the event-level source for the
dashboard aggregate.

| Column | Meaning |
|---|---|
| `arrival_id` | Unique identifier for the observed stop-arrival event. |
| `date_key` | Foreign key to `gold.dim_date.date_key`. |
| `stop_key` | Foreign key to `gold.dim_stop.stop_key`. |
| `trip_key` | Foreign key to `gold.dim_trip.trip_key`. |
| `gtfs_file_version` | GTFS feed version used to match the arrival to dimensions. |
| `gtfs_trip_id` | GTFS trip identifier from the observed arrival. |
| `stop_id` | GTFS stop identifier from the observed arrival. |
| `stop_name` | Stop name resolved from the stop dimension. |
| `line_no` | Route short name from the trip dimension, or the observed line number as fallback. |
| `service_date` | Service date of the arrival. |
| `stop_sequence` | Position of the stop within the trip sequence. |
| `scheduled_arrival` | Scheduled arrival timestamp. |
| `actual_arrival` | Observed arrival timestamp. |
| `delay_minutes` | Arrival delay in minutes, calculated from actual minus scheduled arrival. |
| `distance_meters` | Observed distance from the stop in metres, when available. |
| `is_legacy_mapping` | `true` when an arrival without feed-version tracking was mapped to the current dimensions. |

`gold.fact_stop_arrival` is version-aware: exact feed versions are used when
available, while arrivals created before feed-version tracking are mapped to
the latest current stop and trip versions.

### `gold.stop_arrival_stats`

One row per bus line, stop, service date, and scheduled-arrival hour. This
model summarizes observed Ridango arrivals; GTFS schedule data alone does not
populate it.

| Column | Meaning |
|---|---|
| `line_no` | Bus route number. |
| `stop_id` | GTFS identifier for the stop. |
| `stop_name` | Name of the stop associated with the observed arrival. |
| `date` | Service date of the observed arrival. |
| `hour_of_day` | Hour of the scheduled arrival, from 0 to 23. |
| `total_arrivals` | Count of observed arrivals in this line/stop/date/hour group. |
| `avg_delay_minutes` | Average observed delay in minutes. |
| `on_time_pct` | Percentage of arrivals with a delay of 0–1 minutes. |
| `moderate_delay_pct` | Percentage of arrivals delayed by 2–5 minutes. |
| `severe_delay_pct` | Percentage of arrivals delayed by 6 or more minutes. |

The three percentage columns use a 0–100 scale. The model excludes records
with negative delays or missing line or stop IDs.

## Repository structure

```text
.
├── queries/                            # SQL answering the 5 business questions
│   ├── 01_delay_categories.sql         # Q1: distribution of arrivals by delay category
│   ├── 02_delays_by_line.sql           # Q2: delays by bus line
│   ├── 03_delays_by_stop.sql           # Q3: delays by bus stop
│   ├── 04_delays_by_time.sql           # Q4: delays by time of day / weekday
│   └── 05_reliability_over_time.sql    # Q5: reliability trend over time
├── dags/                               # Airflow orchestration
│   ├── ingest_gtfs.py                  # Loads GTFS data
│   ├── update_gtfs.py                  # Ingests changed feeds and refreshes the warehouse
│   └── refresh_gold.py                 # Rebuilds the analytics models hourly
├── dbt/models/
│   ├── silver/                         # Cleaned GTFS models
│   └── gold/                           # Arrival fact, dimensions, and aggregates
├── dbt/snapshots/                      # Version history for stop and trip dimensions
├── ddl/                                # PostgreSQL initialization and staging SQL
│   ├── 01_create_vehicle_observation.sql
│   ├── 02_create_observed_stop_arrivals.sql
├── src/                                # Ridango polling and event-processing services
├── scripts/                            # Supporting scripts, including MongoDB seeding
│   ├── seed_mongodb.sh
├── data/raw/                           # Local GTFS feed files
├── data/seed/                          # Bundled Ridango sample-poll fixture
└── docs/                               # Architecture
```

## First-time setup and pipeline run

### Start services

Requirements: Docker Desktop, and a running Docker engine. From the repository folder, create a local environment file (copy `.env_example`):

```powershell
if (-not (Test-Path .env)) { Copy-Item .env_example .env }
docker compose config --quiet
```

Edit `.env` for local credentials and ports as needed. It is ignored by Git;
do not commit it. The example credentials are for local development only.

Choose one data mode when starting the project.

Compose profiles control which services start; they do not erase persisted
MongoDB documents. For an existing installation or when switching modes, set
different `MONGO_DATABASE` values in `.env` (for example,
`tartu_bus_live` for live mode and `tartu_bus_demo` for demo mode). Stop the
previous mode with `docker compose down` before changing the value; this keeps
named volumes and their data.
Open the web interfaces using the ports configured in `.env` (defaults shown):

- Airflow: `http://localhost:8081`; use `AIRFLOW_ADMIN_USER` and
  `AIRFLOW_ADMIN_PASSWORD`.
- pgAdmin: `http://localhost:5050`; use `PGADMIN_DEFAULT_EMAIL` and
  `PGADMIN_DEFAULT_PASSWORD`.

To register PostgreSQL in pgAdmin, create a server and set **Host name/address**
to `postgres`, **Port** to `5432`, **Maintenance database** to `postgres`, and
the username/password to `POSTGRES_USER` and `POSTGRES_PASSWORD` from `.env`.
Because pgAdmin itself runs in Docker, use `postgres` as the host. A database
client running directly on Windows should use `localhost` and the configured
`POSTGRES_PORT` (default `5434`). After registering, open the configured
project database (`POSTGRES_DB`, `project18` by default) before running queries
in pgAdmin's Query Tool.



#### Demo mode (seeded MongoDB data)

1. Set `MONGO_DATABASE=tartu_bus_demo` in `.env`. Keep the demo processors
stopped until the bundled GTFS feed has been loaded and verified; otherwise,
seeded observations could be processed against a different feed.

2. Seed the demo data, then build and start the demo services:
```powershell
docker compose --profile demo run --rm mongo-seed
docker compose --profile demo up --build -d
docker compose ps
```

3. Open Airflow. The seed script skips the import if the collection already
contains documents, so use an empty demo database for the first import. Demo
mode does not start the live poller. In Airflow, trigger `ingest_gtfs` to load
the bundled matching feed from `data/raw` into Bronze.
```powershell
docker compose exec airflow-webserver airflow dags trigger ingest_gtfs
```

4. Build Silver:
```powershell
docker compose exec dbt dbt build --select path:models/silver
docker compose exec dbt dbt snapshot
```

5. Before starting the processors, confirm that Silver selected the fixture's
matching GTFS version documented in `data/seed/README.md`:
```sql
SELECT file_version FROM silver.silver_current_gtfs_version;
```
Only continue if the result is
`manual-fb0e3f789d48ebbba35e52441c6b81c1681b88983b2c7c220674cf691cc3a3bc`.

6. After Silver builds successfully and that version is confirmed, start the
demo processors:
```powershell
docker compose --profile demo-processing up -d ridango-cleaner ridango-fact-generator
```

7. Once the seeded observations have been processed, build Gold:
```powershell
docker compose exec dbt dbt build --select path:models/gold
```

Important: Do not trigger `update_gtfs` in demo mode. It downloads a different
GTFS feed that does not match the historical seed observations. Keep the DAG
paused to prevent its daily schedule from switching feeds.

#### Live mode (no MongoDB seed)

1. Set `MONGO_DATABASE=tartu_bus_live` in `.env`.

2. Build and start the live stack:
```powershell
docker compose --profile live up --build -d
docker compose ps
```

3. Open Airflow. In Airflow, trigger `update_gtfs`. It downloads the current GTFS feed, triggers
`ingest_gtfs` only when the feed has changed, then builds Silver, updates the
stop/trip snapshots, and refreshes Gold. The `refresh_gold` DAG rebuilds Gold
hourly so newly processed live observations appear without re-ingesting GTFS.
```powershell
docker compose exec airflow-webserver airflow dags trigger update_gtfs
```

### Live data refresh

In live mode, `update_gtfs` runs daily, reuses the cached feed when it has not
changed, and triggers `ingest_gtfs`. After ingestion succeeds, it builds
Silver, waits for the `silver.observed_stop_arrival` table to exist, and then
builds Gold. It does not wait for arrival rows: Gold can be empty until
Ridango observations have been processed.

`ingest_gtfs` creates `bronze.raw_<filename>` tables from each GTFS file's
headers. Source columns are stored as text; new feed columns are added without
removing older ones, preserving compatibility with previously ingested
versions. The `ddl/` files are for the Ridango observation pipeline, not the
GTFS Bronze tables.

### Reset live Ridango observations

These steps delete all live vehicle observations and generated stop events.
The MongoDB commands below target `tartu_bus_live` and use the default
credentials `project18`/`project18`; replace them with the values from `.env`
if you changed them.

a) Stop anything that can write to those tables:
```powershell
docker compose stop ridango-poller ridango-cleaner ridango-fact-generator
```

b) In pgAdmin’s Query Tool, run:
```sql
-- Remove previous data --
TRUNCATE TABLE
    silver.stop_event_processing,
    silver.observed_stop_arrival,
    silver.vehicle_observation
RESTART IDENTITY;
```

c) Delete all documents from the collection:
```powershell
docker compose exec mongodb mongosh --username project18 --password project18 --authenticationDatabase admin tartu_bus_live --eval "db.ridango_poll_events.deleteMany({})"
```

d) Confirm the collection is empty (the count should be 0):
```powershell
docker compose exec mongodb mongosh --username project18 --password project18 --authenticationDatabase admin tartu_bus_live --eval "db.ridango_poll_events.countDocuments({})"
```

e) Rebuild Gold so it reflects the now-empty arrivals table:
```powershell
docker compose exec dbt dbt build --select path:models/gold
```
f) Restart the live Ridango services:
```powershell
docker compose start ridango-poller ridango-cleaner ridango-fact-generator
```

### Stop services

```powershell
docker compose stop ridango-poller ridango-cleaner ridango-fact-generator
docker compose down
```

### Validate PostgreSQL data

In pgAdmin’s Query Tool, run:
```sql
-- Check validation errors --
SELECT is_valid, validation_error, COUNT(*)
FROM silver.vehicle_observation
GROUP BY is_valid, validation_error;
SELECT outcome, COUNT(*)
FROM silver.stop_event_processing
GROUP BY outcome;
```
```sql
-- Current GTFS version --
SELECT file_version, MAX(loaded_at) AS last_loaded_at
FROM bronze.raw_stops
GROUP BY file_version
ORDER BY last_loaded_at DESC;
```
```sql
-- Count rows in the main Silver models --
SELECT 'stops' AS model, COUNT(*) AS rows FROM silver.silver_stops
UNION ALL
SELECT 'routes', COUNT(*) FROM silver.silver_routes
UNION ALL
SELECT 'trips', COUNT(*) FROM silver.silver_trips
UNION ALL
SELECT 'stop_times', COUNT(*) FROM silver.silver_stop_times;
```
```sql
-- To preview actual stop records --
SELECT stop_id, stop_name, stop_lat, stop_lon, file_version, loaded_at
FROM silver.silver_stops
LIMIT 20;
```