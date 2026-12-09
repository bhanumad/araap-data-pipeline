
# ARAAP — Accident Risk Analytics Platform

An end-to-end data engineering project built on **Microsoft Fabric** that turns 14 years of Victorian
road-crash records into a governed star schema, a severity-risk model, and a live interactive dashboard.

**Live dashboard:** https://bhanuchandu.com/araap_app.html

---

## Overview

ARAAP ingests the public **VicRoads CrashStats (RCIS)** dataset and runs it through a medallion
(bronze → silver → gold) pipeline in Microsoft Fabric. The gold layer is a dimensional star schema
that feeds both a Power BI report and a self-contained web dashboard, alongside a Spark MLlib model
that scores each crash for serious/fatal risk. Every stage is orchestrated by a Fabric Data Pipeline
and logged to an audit table, so each run is reproducible and traceable.

| | |
|---|---|
| **Records** | 202,305 crashes |
| **Coverage** | 2012 – 2025 (14 years) |
| **Geography** | 88 Victorian Local Government Areas |
| **Severity split** | Other injury 126,654 · Serious 72,294 · Fatal 3,353 · Non-injury 4 |
| **Model** | Gradient-Boosted Trees · ROC AUC 0.69 · F1 0.65 |
| **Source** | VicRoads CrashStats (RCIS), CC BY 4.0 |

---

## Architecture & data flow

```mermaid
flowchart TB
  A[VicRoads CrashStats RCIS extract]:::src --> B[Ingestion notebook]

  subgraph LH[Medallion lakehouse - OneLake]
    direction TB
    B --> C[Bronze - raw delta, source of truth]
    C --> D[Silver - typed and conformed]
    D --> E[Silver cleansed - dedupe and FK coalesce]
    E --> F[Gold - star schema]
    F --> G[Data mart - pre-aggregated marts]
  end

  F --> H[Spark MLlib GBT risk model]
  G --> I[Power BI report]
  F --> J[crashes.json export]
  J --> K[GitHub Pages web dashboard]

  P{{Fabric Data Pipeline RunId}} -.batch_id.-> L[(audit.notebook_run_log)]
  B -.run record.-> L
  C -.run record.-> L
  D -.run record.-> L
  E -.run record.-> L
  F -.run record.-> L

  classDef src fill:#eef4fa,stroke:#0c3254,color:#13263b;
```

Six notebooks are chained in a Fabric Data Pipeline. Each writes a run record to the audit log with
the pipeline **RunId** as its `batch_id`, giving row-level lineage for every execution.

---

## Pipeline layers

| Layer | Notebook | Responsibility |
|-------|----------|----------------|
| **Ingestion** | `ingestion` | Pull raw CrashStats extracts into the lakehouse `Files` area |
| **Bronze** | `Bronze` | Land raw data as Delta with no transformation — a replayable source of truth |
| **Silver** | `silver` | Type-cast, standardise columns, conform reference values |
| **Silver cleansed** | `silver_cleansed` | Deduplicate, drop null-key rows, coalesce bad foreign keys to an *Unknown* member |
| **Gold** | `Gold` | Build the dimensional **star schema** (`fact_accident` + conformed dimensions) |
| **Data mart** | `data_mart` | Pre-aggregated marts (`mart.hotspots`, `mart.risk_by_conditions`) that serve the BI layer |

---

## Data model — gold star schema

A single fact table surrounded by conformed dimensions:

- **`fact_accident`** — one row per crash, with surrogate foreign keys and the crash coordinates (`latitude`, `longitude`).
- **`dim_date`** — calendar attributes (year, month, full date, weekday).
- **`dim_time`** — hour of day.
- **`dim_severity`** — ordinal injury severity (Other / Serious / Fatal / Non-injury).
- **`dim_location`** — LGA name and road type.
- **`dim_light_condition`** — daylight / darkness / street-lighting state.
- **`dim_surface_condition`** — dry / wet / muddy / snowy / unknown.

Fact rows with missing or invalid foreign keys are mapped to an **Unknown member** (surrogate key `-1`)
rather than dropped, so data-quality gaps stay visible and auditable instead of silently disappearing.

---

## Machine learning

A **Gradient-Boosted Trees** classifier (Spark MLlib) predicts whether a crash is *serious or fatal*:

- **ROC AUC** 0.69 · **F1** 0.65
- Top predictor: crash manoeuvre (**DCA code**), feature importance 0.42
- Outcome columns are excluded to prevent leakage; the model reads from the cleansed layer, decoupled
  from the BI star schema so modelling and reporting evolve independently.

---

## Data quality & audit

Every notebook writes a row to `audit.notebook_run_log` on each run — rows in, rows out, status, and the
Fabric pipeline **RunId** as `batch_id`. The dashboard surfaces live **Unknown-member counts**
(Surface ≈ 13,640 · Light ≈ 7,960 · Road ≈ 3,961), turning quality gaps into something ticketable
rather than invisible.

---

## Analytics layer

- **Power BI report** — multi-page interactive report over the gold star schema: severity KPIs, an LGA
  hotspot map, condition matrices, and temporal trends with cross-filtering slicers.
- **Web dashboard** (`araap_app.html`) — a self-contained single-page app served on GitHub Pages. It
  reads a `crashes.json` gold-layer export and renders a live Leaflet crash-hotspot map, severity donut,
  a light × surface risk heatmap, temporal breakdowns, and the model/audit panel. No backend, no secrets.

---

## Tech stack

**Microsoft Fabric** (Lakehouse, OneLake, Data Pipelines) · **Apache Spark / PySpark** ·
**Spark SQL** · **Spark MLlib** · **Power BI** · **Leaflet + Esri basemaps** · **GitHub Pages**

---


## Data source & licence

Data: **VicRoads CrashStats / Road Crash Information System (RCIS)**, published under **CC BY 4.0**.
This is a personal, non-commercial portfolio project; all figures are derived analytics, not official
statistics.

## Acknowledgements

Project planning and mentoring by **Vijay**.
