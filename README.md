# fire-analysis-dwhm

A data warehouse of satellite fire detections for Thailand, built for the course
ITCS544 Data Mining and Data Warehousing (Mahidol University, Term 1/2026).

## What is this?

Satellites circle the Earth every day and flag spots on the ground that look like
they are burning. NASA publishes these **fire detections** for free. This project:

1. collects about 14 years of them (2012 to 2026) for Thailand and its surroundings,
2. cleans them and works out which district and which protected area each one is in,
3. stores everything in a database designed for fast questions (a **data warehouse**),
4. runs two **data mining** jobs that find patterns no one searched for by hand.

Questions it can answer in seconds:

- Which provinces burn the most each year?
- How many fires happen inside national parks and wildlife sanctuaries?
- Which district-months burned far more than that district normally does?

## Results at a glance

| | |
|---|---:|
| Fire detections processed | 13.6 million |
| Of those, inside Thailand | 4.4 million |
| Thai detections inside a protected area | **25.3%** |
| Fire events found by clustering | about 300,000 |
| District-months scored for unusual burning | about 140,000 |

Details and per-year tables are in [docs/](docs/). Numbers change a little when the
data is refreshed, so each document says which run it comes from.

## Key terms

| Term | Plain meaning |
|---|---|
| **Fire detection (hotspot)** | One spot a satellite flagged as burning, with a time, a location and a brightness |
| **NASA FIRMS** | NASA's free service that publishes fire detections |
| **MODIS** | A sensor on the Terra and Aqua satellites. Each detection covers about 1 km on the ground |
| **VIIRS** | A newer sensor on the Suomi-NPP, NOAA-20 and NOAA-21 satellites. Sharper: about 375 m per detection |
| **FRP** | Fire radiative power: how much heat a fire gives off, in megawatts |
| **NDVI** | A score for how green and healthy vegetation looks from space. Low means dry or bare |
| **GADM** | A free map of country, province and district borders |
| **Protected area (WDPA)** | A national park, wildlife sanctuary and similar. WDPA is the world database of them |
| **Data warehouse** | A database built for reading and analysis rather than for everyday updates |
| **ETL** | Extract, Transform, Load: the steps that bring raw data in, clean it and load it into the warehouse |
| **Star schema** | A table layout with one big table of events (the fires) surrounded by small lookup tables (date, place, park, ...) |
| **SCD Type 2** | A way to keep history when something changes. Here, a park's record keeps one row per version, so a fire is matched to the park as it was on that date |
| **PostGIS** | An add-on that lets PostgreSQL work with maps and locations |
| **OLAP** | Fast summary questions over big data, such as "fires per province per year" |
| **DBSCAN / ST-DBSCAN** | A clustering method: detections that are close together form a group. The "ST" version also requires them to be close in time |
| **Isolation Forest** | A method that finds unusual rows: those that are easy to separate from all the others |
| **Imputation** | Filling gaps in the data, for example vegetation readings hidden by clouds |
| **Docker** | A tool that runs the database in a ready-made box, so no manual installation is needed |
| **Airflow** | A scheduler that runs all the steps automatically every night |

## How it works

```mermaid
flowchart LR
    A["1. Collect<br/>NASA fire data,<br/>boundaries, parks,<br/>vegetation"] --> B["2. Clean<br/>fix types, remove<br/>duplicates, flag<br/>bad rows"]
    B --> C["3. Place<br/>which district?<br/>which park?"]
    C --> D[("4. Warehouse<br/>star schema<br/>in PostgreSQL")]
    D --> E["5. Analyse<br/>SQL questions,<br/>fire events,<br/>unusual months"]
```

1. **Collect.** Scripts in `data-extraction-scripts/` download fire detections,
   borders, protected areas and vegetation into a `raw/` folder.
2. **Clean.** Types are fixed, exact duplicates removed, and doubtful rows flagged
   (for example gas flares and offshore detections) rather than deleted.
3. **Place.** Each detection is matched to a district and to the protected area it
   lies in, using the park's record as of the fire's date.
4. **Warehouse.** The result is loaded into a star schema (table `fact_active_fire`
   plus lookup tables). Every step checks itself and rolls back if a check fails.
5. **Analyse.** SQL queries and two mining jobs read the warehouse (below).

The database has three areas (schemas): `stage` (work in progress), `dds` (the
finished star schema, the part to query) and `meta` (a log of every run and its
data-quality counts). The layout is described in
[docs/dds_star_schema.md](docs/dds_star_schema.md).

## The two mining jobs

```
data-extraction-scripts/   extraction: one script per source, lands files in raw/ (see extraction_readme.md)
controllers/               ETL and mining jobs, one per step (table below)
init-scripts/              database DDL, run in order 01 → 13 on a fresh database
dags/airflow_dag.py        Airflow DAG: extraction, then steps 1–7 below, daily at 02:00
docs/                      one document per ETL step, with counts for the report
olap/                      the five OLAP queries, one .sql file each (docs/olap_queries.md)
olap_query_results/        their results, query plans and benchmark.csv (written by olap_benchmark.py)
report/                    final report (final_report.pdf / .html) and make_figures.py, which recreates its figures and numbers
docker-compose.yml         PostGIS warehouse + Airflow
```
**1. Fire events (ST-DBSCAN).** One real fire is often seen several times, by
several satellites and on several days. The job groups detections that are within
1.5 km and 2 days of each other into one **fire event**. Isolated detections stay
ungrouped as noise. Result: about 300,000 events, many of them seen by more than one
satellite. Method, tests and parameter choices: [docs/mining.md](docs/mining.md).

**2. Unusual months (Isolation Forest).** For every district and month, the job
compares burning with what that district usually shows in the same calendar month,
adds the vegetation state of the month before (NDVI), and flags the roughly 2% that
look most unusual. Most flags are surges inside protected areas, and the flagged
years match the known bad fire seasons. Details: [docs/mining.md](docs/mining.md).

## Run it yourself

You need Docker Desktop and Python 3.12. The downloaded raw data is not in git: ask
a teammate for the `data-extraction-scripts/raw/` folder, or download it yourself
(takes hours and needs free NASA and Google accounts, see
[extraction_readme.md](extraction_readme.md)).

```bash
# 1. Python packages
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. Start the database only
docker compose up -d postgres_dwh
docker exec fire_dwh_db pg_isready -U dwh_admin -d fire_dwh

# 3. Build the warehouse, in this order (about 1 hour in total)
python controllers/load_stage.py
python controllers/clean_stage.py
python controllers/load_reference.py
python controllers/locate_stage.py
python controllers/load_wdpa.py
python controllers/locate_protected_area.py
python controllers/load_dds.py
python controllers/load_ndvi.py
python controllers/impute_ndvi.py
python controllers/load_ndvi_dds.py
python controllers/mine_fire_events.py
python controllers/mine_district_anomalies.py
```

- Table changes always go in a **new** numbered file (`12_….sql`), never into an
  existing one, so existing databases can be brought up to date.
- Every script is safe to run more than once (`IF NOT EXISTS`, guarded `ALTER`s).
  Scripts 01–10 have been tested on a fresh database; 11–13 were applied to the
  existing one.
- **On a fresh database, the fact table's foreign keys and secondary indexes do not
  exist yet.** `fact_active_fire` gets its primary key from script 10, but its
  foreign keys to the six dimensions, the bridge's foreign keys and the five
  secondary indexes are created by `load_dds.py`, on its first run (it drops and
  recreates them around every bulk load).

> **Never run `docker compose down -v`.** `-v` deletes the database volume, i.e.
> the whole warehouse (13.6M fact rows plus everything in `stage`). `docker compose
> down` or `stop` without `-v` is safe.

## Running the pipeline

Airflow runs steps 0–7 every day (see [With Airflow](#with-airflow) below). To
run them by hand, run them from the repository root in this order. Each job runs
in one transaction and is safe to rerun: it replaces its output (no duplicates)
and logs the run in `meta.event_log`. Run times are from the current full dataset.

| # | Command | Input → output | Time | Doc |
|---|---|---|---:|---|
| 0 | `data-extraction-scripts/run_all.sh` | sources → `raw/` | hours first time | [extraction_readme.md](extraction_readme.md) |
| 1 | `python controllers/load_stage.py` | `raw/firms` → `stage.raw_firms_modis/viirs` (13,576,562 rows) | ~3 min | [etl_staging_reconciliation.md](docs/etl_staging_reconciliation.md) |
| 2 | `python controllers/clean_stage.py` | → `stage.fire_detection_clean` (13,576,064) | ~7 min | [etl_cleaning.md](docs/etl_cleaning.md) |
| 3a | `python controllers/load_reference.py` | `raw/boundaries`, `raw/firms_country` → GADM tables, `dds.dim_location` | ~30 s | [etl_location.md](docs/etl_location.md) |
| 3b | `python controllers/locate_stage.py` | → `stage.fire_detection_location` | ~9 min | [etl_location.md](docs/etl_location.md) |
| 4a | `python controllers/load_wdpa.py` | `raw/wdpa`, `raw/wdpa_historical` → `dds.dim_protected_area` (SCD2) | seconds | [etl_protected_area.md](docs/etl_protected_area.md) |
| 4b | `python controllers/locate_protected_area.py` | → `stage.fire_detection_protected_area` + bridge | ~2 min | [etl_protected_area.md](docs/etl_protected_area.md) |
| 5 | `python controllers/load_dds.py` | stage → `dds` star schema (13,576,064 fact rows) | ~4 min | [dds_star_schema.md](docs/dds_star_schema.md) |
| 6a | `python controllers/load_ndvi.py` | `raw/ndvi` → `stage.raw_ndvi` (4,979,520 rows) | ~1.5 min | [etl_ndvi.md](docs/etl_ndvi.md) |
| 6b | `python controllers/impute_ndvi.py` | → `stage.ndvi_clean` (3,108,620 rows, 938,242 imputed), `stage.ndvi_point` | ~3 min | [etl_ndvi.md](docs/etl_ndvi.md) |
| 6c | `python controllers/load_ndvi_dds.py` | → `dds.fact_ndvi_district_month` (164,433 district-months) | ~35 s | [etl_ndvi.md](docs/etl_ndvi.md) |
| 7a | `python controllers/mine_fire_events.py` | `dds` → `dds.ml_fire_event` (306,689 events) + detection and silhouette tables | ~4 min | [mining.md](docs/mining.md) |
| 7b | `python controllers/mine_district_anomalies.py` | `dds` + NDVI → `dds.ml_district_month_anomaly` (142,137 district-months) | ~35 s | [mining.md](docs/mining.md) |
| 8 | `python controllers/olap_benchmark.py` | `dds` → `olap_query_results/` (5 OLAP queries, timings, plans; read-only; not in Airflow) | ~8 min | [olap_queries.md](docs/olap_queries.md) |
| 9 | `python report/make_figures.py` | `dds` → `report/figures/`, `report/results.json` (read-only; needs `pip install -r report/requirements.txt`; not in Airflow) | ~15 min | [final_report.pdf](report/final_report.pdf) |

- `load_stage.py` is incremental (a file manifest skips files already loaded);
  `--year 2020` loads one year as a test, `--full-reload` starts over.
  `load_ndvi.py` is incremental in the same way.
- Step 6 needs only the GADM tables of step 3a (for `impute_ndvi.py`), not the
  fire data. Step 7b needs step 6c.
- **Rerun everything downstream of a change.** The jobs check that their inputs are
  current (e.g. `load_dds.py` stops if the location or protected-area table is
  out of date), but they don't run the earlier steps for you.
- The two big spatial joins set `enable_parallel_hash = off`: Docker gives the
  container only 64 MB of `/dev/shm`, which a parallel hash join can exceed.
- **Memory.** The heavy jobs read `DWH_WORK_MEM`, `DWH_MAINTENANCE_WORK_MEM` and
  `DWH_PARALLEL_WORKERS` (defaults 256MB / 1GB / 8; `controllers/db_limits.py`).
  On a 4 GB Docker VM with Airflow running, the defaults got Postgres killed for
  running out of memory in `locate_stage.py`. Either stop Airflow while running
  by hand (`docker compose stop airflow-webserver airflow-scheduler`), or export
  lower values first. These settings change speed and memory use only, never
  results.

### With Airflow
Each job is safe to rerun: it replaces its own output. The database runs on
`localhost:5432`, name `fire_dwh`, user `dwh_admin`, password `admin123` (local
development values only).

> **Never run `docker compose down -v`.** The `-v` deletes the database volume,
> which means the whole warehouse. `docker compose stop` is safe.

**To run everything nightly with Airflow:** `docker compose up -d --build`, then open
<http://localhost:8080> (login `airflow` / `airflow`). The pipeline starts as soon as
Airflow is up. Run times, memory settings and Airflow notes are in
[docs/technical_reference.md](docs/technical_reference.md).

## Ask the warehouse a question

```bash
docker exec -it fire_dwh_db psql -U dwh_admin -d fire_dwh
```

```sql
-- Thai fires per province and fire year (August to July)
SELECT d.fire_year_label, l.province_name, count(*) AS fires
  FROM dds.fact_active_fire f
  JOIN dds.dim_date d           USING (date_key)
  JOIN dds.dim_location l       USING (location_key)
  JOIN dds.dim_detection_flag q USING (detection_flag_key)
 WHERE l.in_thailand AND q.dq_pass
 GROUP BY 1, 2
 ORDER BY 1, 3 DESC;
```

The fact table also holds detections outside Thailand and flagged rows, so filter on
`in_thailand` and `dq_pass` as above. Times are Thai local time. Five ready-made
analytical queries with timings are in [docs/olap_queries.md](docs/olap_queries.md).

## Project map

| Folder or file | What it holds |
|---|---|
| `data-extraction-scripts/` | Download scripts, one per data source |
| `controllers/` | The ETL and mining jobs, one script per step |
| `init-scripts/` | Database table definitions, run automatically on first start |
| `dags/airflow_dag.py` | The nightly Airflow schedule |
| `olap/` | The five OLAP queries as `.sql` files |
| `docs/` | One document per step, with the counts used in the report |
| `docker-compose.yml` | The database and Airflow |

Folders and files marked as superseded in
[docs/technical_reference.md](docs/technical_reference.md) are old and due for removal.

## Limits to keep in mind

- **A detection is not a distinct fire.** The same fire can be seen by several
  satellites. Use shares and fire events, not raw counts, to compare.
- **Counts rise as satellites are added** (a second VIIRS satellite in 2018, a third
  in 2024), so recent years look busier partly for that reason.
- **Park borders are the latest version only.** Park membership changes over time,
  but the shapes used are today's.
- **The unusual-month model has no ground-truth labels**, so its flags are
  "unusual", not "confirmed".
- **Land cover is downloaded but not loaded yet.**

The full list is in [docs/technical_reference.md](docs/technical_reference.md).

## Team and course

Shiraj Pradhanang, Shabirullah Azizi, Benjamin Fenelon.
ITCS544 Data Mining and Data Warehousing, Faculty of ICT, Mahidol University, Term 1/2026.

## Data sources

- **NASA FIRMS** active fire data (MODIS and VIIRS), <https://firms.modaps.eosdis.nasa.gov/>
- **WDPA**, UNEP-WCMC and IUCN, Protected Planet, <https://www.protectedplanet.net/>
- **GADM 4.1** administrative boundaries, <https://gadm.org>
- **MOD13Q1 v061** vegetation index (NDVI), NASA LP DAAC, via AppEEARS,
  <https://appeears.earthdatacloud.nasa.gov/>
