# Tartu Bus Delays

## Repository map

```text
dags/       Airflow GTFS and Gold-mart DAGs
dbt/        dbt models, snapshots, sources, and tests
src/        Ridango poller, cleaner, and stop-event generator
queries/    SQL answering the five business questions
ddl/        PostgreSQL schema migrations
data/       Optional MongoDB seed data and raw data for an empty database
```

## Run instructions

* Requirements: Docker Desktop with Docker Compose

Download the source code from [Release Project-2](https://github.com/daivababi/data-engineering-project/releases/tag/Project-2) and extract the contents. Navigate to the extracted directory in a terminal.

Copy the example configuration before the first start:

```bash
cp .env_example .env
```

Start and rebuild the stack:

```bash
docker compose up -d --build
```

### MongoDB

Open Mongo Express: <http://localhost:8082> — `admin` / `pass`.

Open `tartu_bus` → `ridango_poll_events` and refresh the collection. Its
document count should increase about every 15 seconds. New events can have
`success`, `empty`, `error`, or `api_error` status; all are intentionally
stored.

### Airflow

Open Airflow: <http://localhost:8081> — `admin@project18.com` / `project18`.

1. Make sure the `ingest_gtfs`, `ingest_stops`, `update_gtfs` DAGs are unpaused.

2. `update_gtfs` should have started automatically. Make sure it completes all tasks successfully (or skips them). If it didn't start automatically, trigger it manually. Wait for it to finish; it should take about 2 minutes.

3. Unpause and trigger
`build_stop_arrival_stats` and make sure it succeeds; it also runs automatically every 5 minutes.

### pgAdmin

Open pgAdmin: <http://localhost:5050> — `admin@project18.com` / `project18`.

Register the project database:

1. Right-click **Servers** → **Register** → **Server**.
2. On **General**, set any name, for example `Tartu bus project`.
3. On **Connection**, enter host `postgres`, port `5432`, maintenance database
   `project18`, username `project18`, and password `project18`.
4. Save, expand the new server, select the `project18` database, and open
   **Tools** → **Query Tool**.

Run the following in Query Tool:

```sql
SELECT 'vehicle_observation' AS table_name, COUNT(*) AS row_count
FROM silver.vehicle_observation
UNION ALL
SELECT 'observed_stop_arrival', COUNT(*)
FROM silver.observed_stop_arrival
UNION ALL
SELECT 'stop_snapshot', COUNT(*)
FROM silver.stop_snapshot
UNION ALL
SELECT 'trip_stop_schedule_snapshot', COUNT(*)
FROM silver.trip_stop_schedule_snapshot;
```

All row counts should be greater than zero.

Also make sure the reporting mart contains data with the following command:

```sql
SELECT * FROM gold.stop_arrival_stats LIMIT 20;
```

### dbt

Build the dbt models and run their associated tests:

```bash
docker compose exec dbt dbt build
```

To run the tests separately (without rebuilding the models), use:

```bash
docker compose exec dbt dbt test
```

See the [dbt test files](dbt/tests/) for the SQL data tests. A successful run
reports that the selected models and tests passed.

### Streamlit

Open <http://localhost:8501>. The home page shows the row count in
`gold.stop_arrival_stats` to confirm that the dashboard can read the reporting
mart. Set `DASHBOARD_PORT` in `.env` if port 8501 is already in use.

The sidebar discovers the three starter pages in `dashboard/pages/` automatically.
Each contributor can own one page (Live Map, Business Question 1, or Business
Question 2) without editing `dashboard/app.py`. Use `from db import query` for
read-only PostgreSQL queries; pass filter values separately as parameters
(`query(sql, (value,))` with a `%s` placeholder in the SQL). Rebuild after edits
with `docker compose up -d --build dashboard`.

The **Live Map** page uses Folium and OpenStreetMap tiles. It displays active GTFS
stops from `silver.silver_stops` and recent valid bus positions from
`silver.vehicle_observation`. The map refreshes every 15 seconds, matching the
default Ridango polling interval (`POLL_INTERVAL_SECONDS`).

Moving buses use delay-colored arrows with the route number overlaid. Arrow
direction, speed, and driving/stopped status are estimates based on up to four
observations from the previous five minutes. At least three observations spanning
20 seconds are needed to estimate status. Estimated speeds at or below 3 km/h
are shown as stopped; speeds at or above 5 km/h are shown as driving; values in
between are labeled “Slow / uncertain.” A stopped bus is matched to its nearest
active GTFS stop only when it is within 25 metres. Buses with no reliable heading
use a numbered dot instead of a directional arrow.

Positions up to 60 seconds old count as fresh. Older positions are shown in gray
for up to five minutes, then omitted. Marker colors show the most recent recorded
stop-arrival delay for the bus's current trip, not a live delay or ETA: green is
0–1 minutes, yellow is 2–5 minutes, red is 6 or more minutes, and gray means the
delay is unknown or its arrival observation is more than 20 minutes old. Hover
over a bus for its status, estimated speed and direction, nearest stop, last
recorded stop, and delay.


## Business queries

> **Disclaimer:** The available data was collected over a short period. These
> results are suitable for demonstrating the pipeline only and must not be used
> to make public-transport decisions.

The five Project 1 business questions are in [`queries/`](queries/). They query
`gold.stop_arrival_stats` and cover delay categories, lines, stops, scheduled
weekday/hour, and monthly reliability.

Run a file in pgAdmin’s Query Tool, or copy its SQL into the editor and press
**F5**.

Below are screenshots of the query results on my machine. Your results will look different because the repo contains only a small seed dataset, whereas my machine has been collecting data over a longer period.

### 1. [Delay categories](queries/01_delay_categories.sql)

**Question:** What percentage of arrivals to a stop are on time (up to one minute late),
moderately delayed (two to five minutes), or severely delayed (six or more
minutes)?

![Delay categories query result](docs/screenshots/pgadmin/01.jpg)

**Answer:** In this limited dataset, 2% of arrivals were severely delayed by six
or more minutes, while about half were on time (up to one minute late).

### 2. [Delays by line](queries/02_delays_by_line.sql)

**Question:** Which bus lines have the highest proportion of delays?

![Delays by line query result](docs/screenshots/pgadmin/02.jpg)

**Answer:** Line 5 has the highest observed proportion of delayed arrivals.
However, it has only 27 observed arrivals, so this result is less reliable than
the following lines, which have larger samples.

### 3. [Delays by stop](queries/03_delays_by_stop.sql)

**Question:** Which bus stops have the highest proportion of delays?

![Delays by stop query result](docs/screenshots/pgadmin/03.jpg)

**Answer:** Tartu Maja III has the highest observed proportion of delayed
arrivals, although the differences between the listed stops are small.

### 4. [Delays by time](queries/04_delays_by_time.sql)

**Question:** At what time of day and day of the week are delays most frequent?

![Delays by time query result](docs/screenshots/pgadmin/04.jpg)

**Answer:** The observation period is too short to draw meaningful conclusions
about the weekday or scheduled hour with the most delays.

### 5. [Reliability over time](queries/05_reliability_over_time.sql)

**Question:** How does service reliability change over time?

![Reliability over time query result](docs/screenshots/pgadmin/05.jpg)

**Answer:** The available data does not cover a long enough period to identify
a reliability trend. Longer continuous collection, for example through a hosted
deployment, would be needed.

## Shutdown

Stop containers while retaining all database data:

```bash
docker compose down
```

Delete all Docker state for this project, including PostgreSQL, MongoDB,
pgAdmin, and Airflow volumes:

```bash
docker compose down --volumes --remove-orphans --rmi local
```

This does not delete repository files, including raw GTFS files and Mongo seed
data. To also remove generated local runtime artifacts, run:

```bash
rm -rf data/gtfs_versions logs dbt/target dbt/logs
```

## Checkpoint 2 evidence
![Dags](docs/screenshots/airflow/dags.png)
![Dag update_gtfs](docs/screenshots/airflow/dag_update_gtfs.png)
![Dag build_stop_arrival_stats](docs/screenshots/airflow/dag_build_stop_arrival_stats.png)
![Lineage graph](docs/screenshots/airflow/lineage_graph.png)
![Docker desktop](docs/screenshots/docker.png)
