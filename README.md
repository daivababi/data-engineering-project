# Tartu Bus Delays — Data Engineering Project

**Group 18** — Data Architecture & Modeling

## GTFS and dbt pipeline

When the feed changes, the `update_gtfs` Airflow DAG downloads it, assigns a
content-based version, and passes the version and feed path to `ingest_gtfs`
and `ingest_stops`. After both ingestion DAGs succeed, it builds and tests the
Silver models, runs the stop snapshot, waits up to five minutes for the
Ridango fact-generator to create `silver.observed_stop_arrival`, and builds
Gold. Bronze keeps rows for different `file_version` values. Loading the same
version again replaces or updates only that version's rows; other versions
remain. See [Manual GTFS ingestion](#manual-gtfs-ingestion) if you run the
ingestion DAGs directly.

The Silver timetable models select the version with the latest
`bronze.raw_stops.loaded_at` as current and retain `file_version` for lineage.
This relies on `update_gtfs` completing stops ingestion after the other GTFS
tables. When ingesting manually, build and test Silver after both Bronze
ingestion DAGs succeed:

```bash
docker compose exec dbt dbt build --select path:models/silver
```

`silver_stops` includes active stops in Tartu and active stops outside Tartu
that are referenced by the current timetable. A dbt test checks that scheduled
stop IDs exist in the current Bronze feed. A separate warning test checks for
scheduled stops that cannot be matched to Silver. This test reports a warning
without storing failing rows or creating an audit table.

`gold.dim_trip` has one row per GTFS `trip_id` and stores trip details such as
route, service, direction, and headsign. Scheduled stop times are held in
`silver.silver_scheduled_arrivals`.

The Ridango services turn raw poll events into inferred stop events in
`silver.observed_stop_arrival`. The dbt model `gold.stop_arrival_stats` is
built from these observed arrivals, not from the GTFS schedule alone. It can
therefore be empty until poll events have been collected and processed.

### Stop-history status

The normal `update_gtfs` run refreshes this snapshot after building Silver.
For manual ingestion, run `dbt snapshot --select dim_stop_snapshot` after the
Silver build.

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
HAVING SUM(total_arrivals) > 20
ORDER BY delay_percentage DESC
LIMIT 20;
```

### 4. At what time of day and on which day of the week are delays most frequent?

```sql
SELECT
    d.day_of_week,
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
JOIN gold.dim_date d ON s.date = d.full_date
GROUP BY d.day_of_week, s.hour_of_day, s.line_no, s.stop_name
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

This section defines every column in the Gold models and the additional
calculated columns returned by the demo queries.

### `gold.dim_date`

One row per service date in the GTFS calendar.

| Column | Meaning |
|---|---|
| `date_key` | Integer date key in `YYYYMMDD` format. |
| `full_date` | Calendar date. |
| `day_of_week` | Weekday name for `full_date`. |

### `gold.dim_stop`

One row per included stop-history version. It contains Tartu stops from the
stop snapshot.

| Column | Meaning |
|---|---|
| `stop_key` | Surrogate key for the snapshot record. |
| `stop_id` | GTFS stop identifier (natural key). |
| `stop_name` | GTFS stop name. |
| `latitude` | Stop latitude in decimal degrees. |
| `longitude` | Stop longitude in decimal degrees. |
| `valid_from_date_key` | Date key when this snapshot version became valid. |
| `valid_to_date_key` | Inclusive last-valid date key; `99991231` indicates the current version. |
| `is_current` | True when this is the current active snapshot version. |

### `gold.dim_trip`

One row per GTFS trip.

| Column | Meaning |
|---|---|
| `trip_key` | Hash key generated from `trip_id`. |
| `trip_id` | GTFS trip identifier. |
| `route_id` | GTFS route identifier. |
| `line_no` | Short route/line name from the GTFS feed. |
| `route_name` | Long route name from the GTFS feed. |
| `service_id` | GTFS service identifier used to determine operating dates. |
| `direction_id` | GTFS direction indicator, when provided. |
| `trip_headsign` | Destination or direction sign shown for the trip. |
| `trip_headsign_code` | Feed-provided headsign code. |
| `trip_short_name` | Optional short name for the trip. |
| `shape_id` | GTFS shape identifier for the trip's path. |
| `wheelchair_accessible` | GTFS wheelchair-accessibility value. |
| `bikes_allowed` | GTFS bicycle-permission value. |
| `block_id` | GTFS block identifier linking trips operated by the same vehicle. |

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

### Additional demo-query columns

These are calculated result columns, not columns stored in the Gold models.

| Column | Meaning |
|---|---|
| `delay_severity` | Query 1 category label: `on_time`, `moderate`, or `severe`. |
| `percentage` | Query 1's overall percentage of arrivals in each `delay_severity` category. |
| `delay_percentage` | Percentage of arrivals not classified as on time in the selected group; returned by Queries 2–4. |
| `year` | Calendar year extracted from `date`, returned by Query 5. |
| `month` | Calendar month number (1–12) extracted from `date`, returned by Query 5. |

## Repository structure

```text
.
├── queries/                            # SQL answering the 5 business questions
│   ├── 01_delay_categories.sql         # Q1: distribution of arrivals by delay category
│   ├── 02_delays_by_line.sql           # Q2: delays by bus line
│   ├── 03_delays_by_stop.sql           # Q3: delays by bus stop
│   ├── 04_delays_by_time.sql           # Q4: delays by time of day / weekday
│   └── 05_reliability_over_time.sql    # Q5: reliability trend over time
├── dags/                               # Airflow ingestion DAGs
├── dbt/models/
│   ├── silver/                         # Cleaned GTFS models
│   └── gold/                           # Analytics models
├── ddl/                                # PostgreSQL initialization and staging SQL
├── src/                                # Ridango polling and event-processing services
├── scripts/                            # Supporting scripts, including MongoDB seeding
├── data/raw/                           # Local GTFS feed files
├── data/seed/                          # Bundled Ridango sample-poll fixture
└── docs/                               # Architecture and schema diagrams
```

## First-time setup and pipeline run

### Start services

Requirements: Git, Docker Desktop, and a running Docker engine. From the
repository folder, create a local environment file and start the services:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env_example .env }
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

Edit `.env` for local credentials and ports as needed. It is ignored by Git;
do not commit it. The example credentials are for local development only.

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

### Load and build data

1. In Airflow, trigger the `update_gtfs` DAG. It waits for both GTFS ingestion
   DAGs, then builds Silver, runs the stop snapshot, waits for the
   observed-arrival table, and builds Gold. On a first run, the fact-generator
   must start after Silver exists; the DAG waits up to five minutes for it.
   If this wait times out, check the service logs and rerun `update_gtfs` after
   resolving the issue. Do not delete the database merely because a pipeline
   task failed.

   Check the individual task states in Airflow, not just the overall DAG
   status. If `download_and_extract_gtfs` and the ingestion tasks are skipped
   because the feed is unchanged while the PostgreSQL database is new or empty,
   follow [Manual GTFS ingestion](#manual-gtfs-ingestion) to load the local
   `data/raw` feed, then build Silver, run the snapshot, and build Gold.

2. To follow the fact-generator startup, run:

   ```powershell
   docker compose logs -f ridango-fact-generator
   ```

   When the logs show `Starting stop-event generator`, press Ctrl+C to stop
   following the logs. This does not stop the service.

3. Run the SQL files in `queries/` against the configured PostgreSQL database.
   In pgAdmin, open a query file and run it in Query Tool while connected to
   the project database.
   The bundled MongoDB seed is imported only if its collection is empty, and
   the Ridango poller may also collect live events. Events must be processed
   against the loaded GTFS data to produce observed arrivals. If
   `silver.observed_stop_arrival` has no processed events,
   `gold.stop_arrival_stats` will be empty and aggregate queries may return no
   rows or `NULL` percentages. After new arrivals are processed, refresh Gold:

   ```powershell
   docker compose exec dbt dbt build --select path:models/gold
   ```

Use `docker compose down` to stop the services while retaining their data.
`docker compose down -v` also deletes their persistent volumes, including
PostgreSQL, MongoDB, Airflow, and pgAdmin data.
It does not delete the bind-mounted `data/gtfs_versions` cache. After removing
the PostgreSQL volume, `update_gtfs` may see that the feed is unchanged and
skip ingestion, leaving the new database without GTFS data. In that case,
follow the manual-ingestion recovery above.

## Manual GTFS ingestion

For manual ingestion, trigger the `ingest_gtfs` and `ingest_stops` DAGs
separately. Without a feed path in the DAG run configuration, `ingest_gtfs`
reads `.txt` files from `data/raw` and loads all except `stops.txt` into
`bronze.raw_<filename>` tables. Source columns are stored as text, with
`file_version` and `loaded_at` for lineage and load tracking. `ingest_stops`
loads `stops.txt` separately. Both DAGs now default to the version `manual`, so
their Bronze rows match when run with default settings. If you override the
version in either DAG, use the same value for both. The normal `update_gtfs`
DAG passes one content-based version to both ingestion DAGs automatically.

For routine updates, use `update_gtfs`, which coordinates both ingestion DAGs.
If a GTFS file is absent from an ingestion run, its existing Bronze table is
not automatically removed.

After running both ingestion DAGs manually, run the Silver build, stop
snapshot, and Gold build in that order. Before building Gold on a fresh setup,
wait until the fact-generator logs show `Starting stop-event generator`;
otherwise its observed-arrival table may not exist yet.
