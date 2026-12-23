# ARAAP — Accident Risk Analytics Platform

[![Live dashboard](https://img.shields.io/badge/Live-dashboard-0c3254?style=flat-square)](https://bhanuchandu.com/dashboard.html)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Lakehouse-117865?style=flat-square)
![PySpark](https://img.shields.io/badge/PySpark-Spark%20SQL-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-SCD2%20MERGE-00ADD4?style=flat-square)
![Power BI](https://img.shields.io/badge/Power%20BI-DirectLake-F2C811?style=flat-square&logo=powerbi&logoColor=black)
![Azure Key Vault](https://img.shields.io/badge/Azure-Key%20Vault-0078D4?style=flat-square)
![DuckDB-Wasm](https://img.shields.io/badge/DuckDB-Wasm-FFF000?style=flat-square&logo=duckdb&logoColor=black)
![Data: CC BY 4.0](https://img.shields.io/badge/Data-CC%20BY%204.0-lightgrey?style=flat-square)

An end-to-end data engineering project built on **Microsoft Fabric** that turns the full multi-table
Victorian road-crash dataset into a governed **galaxy (constellation) star schema**, pre-aggregated
marts, a severity-risk model, a DirectLake semantic model, and a live in-browser dashboard.

**Live dashboard:** https://bhanuchandu.com/dashboard.html

---

## Contents

- [Overview](#overview)
- [Repository layout](#repository-layout)
- [Architecture & data flow](#architecture--data-flow)
- [Pipeline layers](#pipeline-layers)
- [Data model: gold galaxy schema](#data-model-gold-galaxy-schema)
- [Marts](#marts)
- [Data quality & audit](#data-quality--audit)
- [Metadata-driven design](#metadata-driven-design)
- [Running the pipeline](#running-the-pipeline)
- [Semantic model](#semantic-model)
- [Machine learning](#machine-learning)
- [Analytics layer](#analytics-layer)
- [Tech stack](#tech-stack)
- [Engineering practices](#engineering-practices)
- [Data source & licence](#data-source--licence)
- [Acknowledgements](#acknowledgements)

---

## Overview

ARAAP ingests the public **VicRoads CrashStats / Road Crash Information System (RCIS)** data,
published on the **Transport Victoria Open Data** portal. It runs the data through a metadata-driven
medallion pipeline (**bronze → silver → gold → mart**) in Microsoft Fabric.

The platform was rebuilt from a single flat crash file into the **full 9-table normalized model**,
which makes person-, vehicle- and event-level analysis possible. Every notebook reads one config file,
`metadata.production.json`, and writes its run record and quality checks to a shared `audit` schema.

| | |
|---|---|
| **Source tables** | 9 (accident, person, vehicle, accident_event, node, accident_location, atmospheric_cond, road_surface_cond, sub_dca) |
| **Fact grains** | Crashes **203,100** · Persons **474,221** · Vehicles **370,635** · Events **333,352** (latest run) |
| **Gold model** | 4 fact tables · 15 dimensions · 18 fact → dimension keys |
| **Marts** | 5 pre-aggregated tables |
| **Coverage** | 2012 – 2026 |
| **Geography** | Victorian Local Government Areas, lat/long per crash |
| **History** | SCD Type 2 on `accident` and `person` |
| **Model** | Gradient-Boosted Trees · ROC AUC 0.69 · F1 0.65 |
| **Source** | VicRoads CrashStats (RCIS) · Transport Victoria Open Data · CC BY 4.0 |

---

## Repository layout

```
araap-data-pipeline/
├── metadata.production.json      # single config: entities, columns, types, load mode, DQ rules, lookups
├── Bronze_notebook/
│   ├── ingestion (1).ipynb       # download the 9 CSVs from the Open Data API
│   └── Bronze.ipynb              # land raw CSVs as Delta + lineage columns
├── Silver_notebooks/
│   ├── cleaning.ipynb            # type, trim, dedupe -> silver.stg_*
│   ├── data_quality.ipynb        # run config-declared rules on silver.stg_*
│   └── SCD2.ipynb                # promote stg_* -> silver.* (SCD2 or overwrite)
├── Gold_notebook/
│   ├── gold_utils.ipynb          # shared helpers, loaded with %run
│   ├── gold_dims .ipynb          # 15 dimensions
│   ├── gold_facts.ipynb          # 4 fact tables
│   ├── gold_audit.ipynb          # grain + FK integrity checks
│   └── gold_mart.ipynb           # 5 marts + reconciliation check
└── gold_files/                   # local Parquet export of gold.* and mart.* (git-ignored)
```

The semantic model, ML notebook, Power BI report, Fabric Data Pipeline definition and web dashboard
are part of the platform but are not stored in this repository.

---

## Architecture & data flow

```mermaid
flowchart TB
  A[Transport Victoria Open Data - CrashStats RCIS API]:::src --> B[ingestion - KeyID from Key Vault]

  subgraph LH[Medallion lakehouse - OneLake]
    direction TB
    B --> C[Bronze - raw delta + lineage + row_hash]
    C --> D[Silver cleaning - typed, cleaned stg_ tables]
    D --> E[Silver data_quality - metadata DQ rules]
    D --> F[Silver scd2 - SCD2 history for accident and person]
    F --> G[Gold dimensions and facts - galaxy star schema]
    G --> H[Gold audit - grain and FK integrity]
    G --> M[Mart - pre-aggregated marts]
  end

  G --> SM[DirectLake semantic model - built as code]
  SM --> PBI[Power BI report]
  G --> PX[Parquet export]
  M --> PX
  PX --> WEB[Web dashboard - DuckDB-Wasm]
  G --> ML[Spark MLlib GBT risk model]

  P{{Fabric Data Pipeline RunId}} -.pipeline_run_id.-> B & C & D & E & F
  B & C & D & E & F -.run log.-> RL[(audit.notebook_run_log)]
  D & E -.quality signals.-> DQ[(audit.data_quality)]
  H -.checks.-> DQ
  M -.reconciliation.-> DQ

  classDef src fill:#eef4fa,stroke:#0c3254,color:#13263b;
```

A Fabric Data Pipeline runs the notebooks in order and passes its **RunId** to the ingestion, bronze
and silver notebooks as the `pipeline_run_id` parameter. That RunId becomes the shared `batch_id`
for those layers. Run by hand, each notebook generates a timestamp id instead. The gold audit and mart
notebooks tag their checks with their own ids (`gold_<timestamp>`, `mart_<timestamp>`).

---

## Pipeline layers

| Layer | Notebook | What it does |
|-------|----------|--------------|
| **Ingestion** | `ingestion` | Reads the source list from `Files/root_api.json`, pulls the API key from **Azure Key Vault** at run time, and streams each CSV in 1 MB chunks into `Files/dataset/`. Skips sources with a missing or placeholder URL and fails the run if a download fails. |
| **Bronze** | `Bronze` | Creates the `bronze`, `silver`, `cleansed`, `gold` and `audit` schemas. Reads each CSV as all-string (no type inference), makes column names Delta-safe, and stamps the lineage columns `_ingested_at_utc`, `_source_file`, `_batch_id` and a SHA-256 `_row_hash`. Writes `bronze.<table>`. |
| **Silver: cleaning** | `cleaning` | Keeps only configured columns, casts to declared types (date/timestamp formats come from the config), trims strings, turns `""` into NULL and drops exact duplicate rows. Writes `silver.stg_<table>`. Before casting it records **cast failures**, **schema drift** (new source columns) and **missing columns**. Optional `only_entities` parameter runs a subset of tables. |
| **Silver: data quality** | `data_quality` | Runs each entity's declared rules against `silver.stg_*` and appends results to `audit.data_quality`. With `fail_on_error = True` it acts as a gate and raises when an error-level rule is breached. |
| **Silver: SCD2** | `SCD2` | Promotes staging to `silver.<table>`. `accident` and `person` get **SCD Type 2** history through a Delta `MERGE` with `_row_hash` change detection (`_effective_from`, `_effective_to`, `_is_current`). The other 7 tables are overwritten. |
| **Gold: shared** | `gold_utils` | Helpers loaded with `%run`: `publish()` (overwrite + row count), `current()` (current SCD2 rows only), `dedupe()` and the reference sets from the config. |
| **Gold: dimensions** | `gold_dims` | Builds 15 dimensions from reference sets, source lookups, the calendar and geography. |
| **Gold: facts** | `gold_facts` | Builds 4 fact tables through a single `build_fact()` helper that maps output columns to expressions. |
| **Gold: audit** | `gold_audit` | Row counts, grain uniqueness and FK orphan checks, written to `audit.data_quality`. |
| **Mart** | `gold_mart` | 5 aggregate tables in the `mart` schema plus a reconciliation check against `fact_accident`. |

### SCD2 details

- **Compare window:** `compare_window_days` (default 365) limits the merge to recent crashes. `person`
  rows are windowed through their crash's `ACCIDENT_DATE`. Set it to `0` to compare full history.
- **Key safety:** rows are deduplicated on the business key before the merge (deterministically, by
  `_row_hash`), and any collapsed rows are reported.
- **Idempotent:** if nothing changed or arrived, the merge is skipped. The first run seeds every row as current.

---

## Data model: gold galaxy schema

Four fact tables at their natural grain share conformed dimensions (a *fact constellation*). All
facts carry `ACCIDENT_NO` and `date_key`, so they can be analysed together.

```mermaid
erDiagram
  fact_accident ||..o{ fact_person : "ACCIDENT_NO"
  fact_accident ||..o{ fact_vehicle : "ACCIDENT_NO"
  fact_accident ||..o{ fact_accident_event : "ACCIDENT_NO"

  dim_date ||--o{ fact_accident : "date_key"
  dim_date ||--o{ fact_person : "date_key"
  dim_date ||--o{ fact_vehicle : "date_key"
  dim_date ||--o{ fact_accident_event : "date_key"
  dim_time ||--o{ fact_accident : "time_key"
  dim_severity ||--o{ fact_accident : "severity_key"
  dim_severity ||--o{ fact_person : "inj_level_key"
  dim_accident_type ||--o{ fact_accident : "accident_type_key"
  dim_light_condition ||--o{ fact_accident : "light_condition_key"
  dim_road_geometry ||--o{ fact_accident : "road_geometry_key"
  dim_dca ||--o{ fact_accident : "dca_key"
  dim_surface_condition ||--o{ fact_accident : "surface_condition_key"
  dim_atmospheric_cond ||--o{ fact_accident : "atmospheric_cond_key"
  dim_location ||--o{ fact_accident : "location_key"
  dim_sex ||--o{ fact_person : "sex_key"
  dim_age_group ||--o{ fact_person : "age_group_key"
  dim_road_user_type ||--o{ fact_person : "road_user_type_key"
  dim_vehicle_type ||--o{ fact_vehicle : "vehicle_type_key"

  fact_accident {
    string ACCIDENT_NO PK
    int date_key FK
    int time_key FK
    int severity_key FK
    int accident_type_key FK
    int light_condition_key FK
    int road_geometry_key FK
    string dca_key FK
    int surface_condition_key FK
    int atmospheric_cond_key FK
    bigint location_key FK
    int no_persons
    int no_killed
    int no_inj_serious
    int no_inj_other
    int no_of_vehicles
  }
  fact_person {
    string ACCIDENT_NO PK
    string PERSON_ID PK
    int date_key FK
    string sex_key FK
    string age_group_key FK
    string road_user_type_key FK
    int inj_level_key FK
    int person_count
    int is_killed
  }
  fact_vehicle {
    string ACCIDENT_NO PK
    string VEHICLE_ID PK
    int date_key FK
    string vehicle_type_key FK
    int total_occupants
    int vehicle_count
  }
  fact_accident_event {
    string ACCIDENT_NO PK
    int EVENT_SEQ_NO PK
    int date_key FK
    string event_type
    string object_type
    int event_count
  }
  dim_date {
    int date_key PK
    date full_date
    int year
    int quarter
    int month
    boolean is_weekend
  }
  dim_time {
    int time_key PK
    string time_band
    boolean is_peak
  }
  dim_location {
    bigint location_key PK
    string LGA_NAME
    string DEG_URBAN_NAME
    double LATITUDE
    double LONGITUDE
    string ROAD_NAME
  }
  dim_severity {
    int severity_key PK
    string severity_desc
  }
  dim_sub_dca {
    string sub_dca_key PK
    string sub_dca_desc
  }
```

Solid lines are the 18 fact → dimension keys. Dotted lines are the shared `ACCIDENT_NO` between
facts. The other dimensions all have the same shape, a key and a description, so their columns are
omitted.

**Facts**

| Table | Grain | Keys | Measures / attributes |
|-------|-------|------|-----------------------|
| `fact_accident` | one row per crash | date, time, severity, accident_type, light_condition, road_geometry, dca, surface_condition, atmospheric_cond, location | `no_persons`, `no_killed`, `no_inj_serious`, `no_inj_other`, `no_not_injured`, `no_of_vehicles`, `speed_zone`, `police_attend` |
| `fact_person` | `ACCIDENT_NO` + `PERSON_ID` | date, sex, age_group, road_user_type, inj_level | `person_count`, `is_killed`, seating position, helmet/belt worn, taken to hospital |
| `fact_vehicle` | `ACCIDENT_NO` + `VEHICLE_ID` | date, vehicle_type | `vehicle_count`, `total_occupants`, make, year of manufacture, fuel type, damage level, traffic control |
| `fact_accident_event` | `ACCIDENT_NO` + `EVENT_SEQ_NO` | date | `event_count`, event type, object type, vehicle 1 / vehicle 2 ids |

**Dimensions (15)**

| Kind | Dimensions | Built from |
|------|------------|------------|
| Reference | `dim_severity`, `dim_accident_type`, `dim_light_condition`, `dim_road_geometry`, `dim_surface_condition`, `dim_atmospheric_cond`, `dim_sex` | `reference_data.sets` in the config |
| Lookup | `dim_dca`, `dim_sub_dca`, `dim_road_user_type`, `dim_vehicle_type`, `dim_age_group` | distinct code/description pairs in silver |
| Calendar | `dim_date` (year, quarter, month, day, weekend flag), `dim_time` (24 hours, time band, peak flag) | crash dates; generated hours |
| Geography | `dim_location` (LGA, urban type, postcode, lat/long, road name/type, direction) | `node` + `accident_location` |

`dim_sub_dca` is a standalone lookup: no fact table references it yet.

Design decisions:
- **Unknown members.** Integer reference sets and `dim_date`/`dim_time` include a `-1` row, and string
  sets include `'U'`. In the facts, NULL foreign keys are mapped to `-1`, `'U'`, `'UNK'` or `'Unknown'`,
  so incomplete rows are kept rather than dropped.
- **One location per crash.** `node` is deduplicated to one row per crash, preferring rows with
  coordinates, and `accident_location` to one row per crash, preferring rows with a road name. The
  multi-row source tables therefore never inflate the facts. `location_key` is `xxhash64(ACCIDENT_NO)`.
- **Primary conditions.** Weather and surface are joined on `SEQ = 1`, the primary condition per crash.
- **Role-playing dimension.** `dim_severity` serves as both crash severity (`severity_key`) and person
  injury level (`inj_level_key`).

---

## Marts

| Mart | Grain | Metrics |
|------|-------|---------|
| `mart_crashes_by_lga_year` | LGA × year | crashes, fatal crashes, persons killed, persons seriously injured |
| `mart_crashes_by_time` | time band × peak × day of week | crashes, persons killed |
| `mart_road_user_risk` | road user type | persons, persons killed, fatality rate % |
| `mart_conditions_risk` | light condition | crashes, persons killed, fatality rate % |
| `mart_monthly_trend` | year × month | crashes, persons killed |

---

## Data quality & audit

Data quality is **declarative**: rules live in `metadata.production.json`, and a generic runner
evaluates them. Two audit tables collect the results:

- **`audit.notebook_run_log`**: one row per notebook run (ingestion through SCD2), with batch id,
  rows in/out/delta, status, message and duration.
- **`audit.data_quality`**: one row per check, with table, column, metric, value and status
  (`ok` / `warn` / `error`).

Checks by layer:

| Layer | Checks |
|-------|--------|
| Cleaning | `cast_failure` (a value that would silently become NULL on cast), `new_source_columns` (schema drift), `missing_column`, `bronze_missing` |
| Data quality | `not_null`, `unique`, `accepted_values` (against a reference set), `non_negative`, `range` (min/max may be `today`) |
| Gold audit | `row_count` for every gold table; `grain_duplicates` per fact; `grain_vs_source` (fact_accident = current accidents); `fk_orphans` for every `*_key` column, derived by naming convention |
| Mart | `row_count` per mart; `recon_vs_fact_accident` (mart crash total must not exceed the fact total) |

Source codes outside the reference set are not hidden. They show up as `accepted_values` warnings in
silver and as `fk_orphans` in the gold audit, so quality gaps can be tracked and fixed.

---

## Metadata-driven design

`metadata.production.json` describes every source table:

- `source.path_pattern`: where the CSV lands
- `columns`: name, type (`string`, `integer`, `double`, `date`, …) and optional format
- `silver_mode`: `scd2` or `overwrite`, plus `scd2_business_key`
- `data_quality`: rule list, each with a severity (`error` / `warn`)
- `reference_data.sets`: code → label lookups, used by DQ rules and gold dimensions

Keys starting with `_` are comments and are removed before use. No table names are hard-coded in the
bronze and silver notebooks, so **adding a source table is a configuration change, not new code**.

---

## Running the pipeline

1. In a Fabric lakehouse, upload `metadata.production.json` and `root_api.json` (source list: `base_url`
   plus a `relative_url` and `path_pattern` for each source) to `Files/`.
2. Store the Open Data API key in Azure Key Vault and give the workspace identity access to it.
3. Run the notebooks in order:
   `ingestion → Bronze → cleaning → data_quality → SCD2 → gold_dims → gold_facts → gold_audit → gold_mart`.
   In a Fabric Data Pipeline, pass `@pipeline().RunId` to the `pipeline_run_id` parameter of the
   ingestion, bronze and silver notebooks.
4. Review `audit.notebook_run_log` and `audit.data_quality` for the run.

Notebook parameters:

| Notebook | Parameter | Default | Effect |
|----------|-----------|---------|--------|
| ingestion, Bronze, cleaning, data_quality, SCD2 | `pipeline_run_id` | `""` | shared batch id; blank = timestamp |
| cleaning | `only_entities` | `""` | comma-separated subset of tables |
| data_quality | `fail_on_error` | `False` | raise if any error-level rule fails |
| data_quality | `source_schema`, `table_prefix` | `silver`, `stg_` | which tables to check |
| SCD2 | `compare_window_days` | `365` | merge window; `0` = full history |

---

## Semantic model

A **DirectLake** semantic model over the gold tables is built **as code** with Semantic Link Labs
rather than by hand in the UI:
- The **18 fact → dimension relationships** (the `*_key` columns above) are defined in code:
  many-to-one, single-direction and under version control.
- A starter set of DAX measures, with `dim_date` marked as the date table.
- DirectLake reads the gold Delta tables directly from OneLake, so there is no import or refresh step.
  It runs on an **F2 capacity**.

---

## Machine learning

A **Gradient-Boosted Trees** classifier (Spark MLlib) predicts whether a crash is *serious or fatal*:
- **ROC AUC** 0.69 · **F1** 0.65
- Top predictor: crash manoeuvre (**DCA code**).
- Outcome columns are excluded to prevent leakage. The model reads from the cleansed layer, separate
  from the BI star schema.
- Next step: add the person- and vehicle-level features from the normalized model.

---

## Analytics layer

- **Power BI report**: a multi-page interactive report on the semantic model, with severity KPIs, an
  LGA hotspot map, condition matrices and temporal trends with cross-filtering.
- **Web dashboard** (`dashboard.html`): a self-contained single-page app. It queries the Parquet
  export of the gold and mart tables in the browser with **DuckDB-Wasm**. It shows a Leaflet
  crash-hotspot map, severity and road-user breakdowns, condition risk, temporal trends and the
  model/audit panel. There is no backend and no secrets.

---

## Tech stack

**Microsoft Fabric** (Lakehouse, OneLake, Data Pipelines, DirectLake) · **Apache Spark / PySpark** ·
**Spark SQL** · **Delta Lake** (SCD2 MERGE) · **Spark MLlib** · **Semantic Link Labs** · **Power BI** ·
**DuckDB-Wasm** · **Leaflet + Esri basemaps** · **Azure Key Vault** · **Azure DevOps** · **GitHub Pages**

---

## Engineering practices

- **Modular notebooks** with one job each, and a shared `gold_utils` library loaded with `%run`.
- **Config-driven** bronze and silver layers from a single metadata file.
- **Secrets in Azure Key Vault**: the API key is fetched at run time and is never committed.
- **Lineage on every row**: source file, ingest time, batch id and row hash.
- **Idempotent loads**: overwrite for snapshots and hash-based SCD2 merges for history.
- **Data files are git-ignored** (`*.csv`, `*.parquet`), as are `.env` files.
- **Version control & CI/CD** through Azure DevOps Git integration.

---

## Data source & licence

Data: **VicRoads CrashStats / Road Crash Information System (RCIS)**, via the **Transport Victoria Open
Data** portal, published under **CC BY 4.0**. This is a personal, non-commercial portfolio project. All
figures are derived analytics, not official statistics.

## Acknowledgements

Project planning and mentoring by **Vijay**.
