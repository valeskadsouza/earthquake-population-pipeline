https://github.com/valeskadsouza/earthquake-population-pipeline.git


# Earthquake Risk & Population Exposure – a Databricks Lakehouse


**Name:** Valeska Joshna Dsouza · MSc Applied Data Science and Analytics, SRH University (Campus Hamburg)
**Course:** Data Engineering – Final Project, Winter 2026

This project combines a **real object-store source** (USGS earthquake CSV files) with a **synthetic database source**
(a population grid table). Both are processed through a **Medallion architecture** (Bronze → Silver → Gold) on
**Databricks Free Edition**, and the results are reported in an **AI/BI dashboard** that updates automatically when
new data arrives.

---

## 1. Business objectives

| # | Objective | Question answered | Dashboard visual |
|---|-----------|-------------------|------------------|
| **BO1** | **Seismic activity monitoring** | How many earthquakes happen, when, and where? | ① Earthquakes per month (line) · ② Top 10 regions by earthquakes (bar) |
| **BO2** | **Population exposure** | How many people live in areas hit by strong earthquakes (M ≥ 4.5)? | ③ Exposed population per year (bar) · ④ Share of exposed population by region (pie, top 5 + Others) |

A second dashboard page, **Data Health**, makes the pipeline observable: duplicates, rejected rows, schema drift
and row counts, with an OK / ALERT status.

---

## 2. Architecture

```mermaid
flowchart LR
  subgraph Sources
    A["USGS earthquake CSV files<br/>(REAL · Object Store)<br/>Volume: source_files.landing/earthquakes"]
    B["Population grid table<br/>(SYNTHETIC · Database)<br/>source_db.population_grid"]
  end
  subgraph Bronze["Bronze (raw, append-only)"]
    A1[quake_bronze.earthquakes_raw]
    B1[quake_bronze.population_raw]
  end
  subgraph Silver["Silver (clean, typed, de-duplicated)"]
    A2[quake_silver.earthquakes]
    B2[quake_silver.population_grid]
    Q[(quarantine tables)]
  end
  subgraph Gold["Gold (business + data health)"]
    G1[quake_monthly / quake_by_region]
    G2[exposure_yearly / exposure_by_region]
    H[data_health / data_freshness]
  end
  A -- "Auto Loader (new files only)" --> A1 --> A2
  B -- "incremental extract (updated_at watermark)" --> B1 --> B2
  A2 & B2 -- "join on 1° grid cell + year" --> G2
  A2 --> G1
  A2 & B2 -.-> Q
  M[(quake_ops.dq_metrics)] --> H
  G1 & G2 & H --> D["AI/BI Dashboard"]
```

**Orchestration:** one Databricks **Job** with a single task that runs `notebooks/2_pipeline`
(Bronze → Silver → Gold). It has a **file-arrival trigger** on
`/Volumes/workspace/source_files/landing/earthquakes/`, so a new file starts the pipeline automatically.
Changes in the database source are picked up on the next run (**Run now**).

---

## 3. Data sources

| | Source 1 – Earthquakes | Source 2 – Population grid |
|---|---|---|
| Type | **Real** data | **Synthetic** data |
| Storage | **Object store** – CSV files in a Unity Catalog Volume | **Database** – Delta table `workspace.source_db.population_grid` |
| Size | **1,732,052 rows** (all magnitudes, 2015–2025, 11 yearly CSV files) | 64,800 grid cells × 22 years = **1,425,600 rows** |
| Key | `id` (USGS event id) | `cell_id` + `year` |
| Join key | `cell_id` = `floor(latitude)_floor(longitude)`, `year` | `cell_id`, `year` |
| How new data arrives | new CSV files dropped into the volume | rows updated or inserted (`updated_at` changes) |

**Citation (real data):**
U.S. Geological Survey (USGS), Earthquake Hazards Program, *ANSS Comprehensive Earthquake Catalog (ComCat)*,
FDSN Event Web Service <https://earthquake.usgs.gov/fdsnws/event/1/>; live feed
<https://earthquake.usgs.gov/earthquakes/feed/v1.0/csv.php>. Public domain (U.S. Government work). Accessed December 2026.

**Synthetic data:** generated in `notebooks/1_setup.py` with a fixed seed, so it is reproducible. Each 1° × 1° cell
gets a base population (skewed distribution, about 35 % of non-polar cells inhabited), an annual growth rate
(0.2–2.2 %), an urban share and a building count. **The population figures are not real.** They demonstrate
how the two sources are combined.

The CSV files are not stored in this repository (too large). Run `data_prep/download_usgs_earthquakes.py` to
recreate them.

---

## 4. Medallion layers

| Layer | Tables | What happens |
|---|---|---|
| **Bronze** | `quake_bronze.earthquakes_raw`, `quake_bronze.population_raw` | Raw copy. All earthquake columns are kept as STRING, plus `_source_file`, `_ingested_at` and `_rescued_data`. Append-only, new data only. |
| **Silver** | `quake_silver.earthquakes`, `quake_silver.population_grid`, `*_quarantine` | Safe typing (`try_cast`), quality rules, de-duplication with `MERGE` (newest version wins), enrichment (`region`, `year`, `cell_id`). |
| **Gold** | `quake_monthly`, `quake_by_region`, `exposure_yearly`, `exposure_by_region`, views `data_health`, `data_freshness` | Aggregations for the dashboard, rebuilt on every run. |
| **Ops** | `quake_ops.dq_metrics`, `quake_ops.watermarks` | Quality metrics per run and bookmarks for incremental loading. |

**Exposure definition:** a grid cell is *exposed* in a year if at least one earthquake with magnitude ≥ 4.5 had its
epicentre in that cell. `exposed_population` is the sum of the population of all exposed cells.

---

## 5. Robustness

| Scenario | How the pipeline handles it |
|---|---|
| **Schema change** (new or renamed column) | Auto Loader runs with `schemaEvolutionMode = rescue`: unknown columns go to `_rescued_data` instead of failing. Silver recognizes known alternative names (e.g. `mag` → `magnitude`, `lat` → `latitude`). The DB source uses `mergeSchema`. |
| **Wrong data types / garbage values** | Bronze stores strings; Silver uses `try_cast`, so bad values become NULL and the row is quarantined instead of crashing the job. |
| **Invalid records** | Rules (missing id, invalid time, latitude ∉ [-90, 90], longitude ∉ [-180, 180], magnitude ∉ [-2, 10]; population < 0, year ∉ [1900, 2100]) send rows to `*_quarantine` with a `dq_reason`. |
| **Duplicates / re-delivered data** | The Auto Loader checkpoint never reads the same file twice; `row_number()` removes duplicates inside a batch; `MERGE` on the business key only updates when the record is newer. |
| **Re-runs / failures** | Watermarks move only after a successful write, and Gold is fully rebuilt, so every run is idempotent. The Job retries once. |
| **Event revisions** (USGS corrects magnitudes) | `MERGE … WHEN MATCHED AND s.updated_ts > t.updated_ts THEN UPDATE`. |

## 6. Observability

Every pipeline run appends one row per source to `quake_ops.dq_metrics`:
`rows_in, duplicates, duplicate_rate, quarantined, quarantine_rate, schema_drift_rows, rows_merged`.

* `quake_gold.data_health`: latest run per source; **status = ALERT** if the duplicate rate is > 5 %, the quarantine
  rate is > 2 %, or any schema drift was detected.
* `quake_gold.data_freshness`: total rows and newest record per source.
* Dashboard page **Data Health**: health table, row counters for both sources, and a duplicate-rate-per-run chart.

---

## 7. How to run it

1. **Download the real data** (laptop, Python 3): `python data_prep/download_usgs_earthquakes.py`
   → writes `data/earthquakes/earthquakes_2015.csv … earthquakes_2025.csv` and prints the total row count.
2. In Databricks Free Edition, import the three notebooks from `notebooks/` (Workspace → Import).
3. Run **`1_setup`**: it creates the schemas and volumes, and generates the synthetic population table.
4. Upload the yearly CSV files to **Catalog → workspace → source_files → landing → earthquakes**.
5. Create a **Job** with one notebook task (`2_pipeline`, serverless, 1 retry) and a **File arrival** trigger on
   `/Volumes/workspace/source_files/landing/earthquakes/` → **Run now**.
6. Create the **AI/BI dashboard** from the queries in `dashboard/dashboard_datasets.sql`
   (or import `dashboard/*.lvdash.json`).

## 8. Testing (new data → dashboard updates automatically)

All tests are in **`notebooks/3_tests.py`**. Cell 1 builds four test files from the live USGS feed (`all_week.csv`);
Cell 2 drops one of them into the watched folder; Cell 6 changes the database source.

| Test | Action | Expected result |
|---|---|---|
| **A – New real data** | Cell 2 with `TEST = "A"` | The Job starts automatically (file-arrival trigger); chart 1 gets the new month |
| **B – Duplicates** | Cell 2 with `"B"` (30 % repeated rows) | Data Health: **ALERT**, high duplicate %; no double counting in Silver |
| **C – Schema change** | Cell 2 with `"C"` (`mag` renamed to `magnitude` + extra column) | The Job still succeeds, magnitudes are filled, schema drift > 0 → **ALERT** |
| **D – Bad rows** | Cell 2 with `"D"` (impossible latitudes, text magnitudes) | Invalid rows go to `earthquakes_quarantine`, quarantine % shown → **ALERT** |
| **E – New DB data** | Cell 3 (+10 % population around Japan for 2024–2025), then **Run now** | Only changed rows are extracted; exposure for 2024–2025 increases |

---

## 9. Repository structure

```
├── README.md
├── PROMPTS.md                         # prompts used with AI tools (course requirement)
├── download_usgs_earthquakes.py       # downloads the real USGS data (runs on a laptop)
├── notebooks/
│   ├── 1_setup.py                     # schemas, volumes, synthetic population database
│   ├── 2_pipeline.py                  # Bronze → Silver → Gold + data health (run by the Job)
│   └── 3_tests.py                     # test files A–D and the database update
├── dashboard/
│   ├── dashboard_datasets.sql         # SQL behind every dashboard visual
│   └── *.lvdash.json                  # exported dashboard definition
└── docs/
    └── screenshots/                   # dashboard and job screenshots
```

## 10. Tech stack

Databricks Free Edition (serverless) · Unity Catalog (catalog `workspace`, Volumes) · Delta Lake (ACID, `MERGE`) ·
Auto Loader · PySpark / Spark SQL · Lakeflow Jobs (file-arrival trigger) · Databricks AI/BI Dashboards · GitHub.

## 11. Limitations & next steps

* The population source is synthetic, so the exposure numbers illustrate the method, not reality.
* Exposure counts only the epicentre grid cell (no shaking radius). A next step would add a distance buffer per magnitude.
* Region names come from the USGS `place` text, so some regions appear with slightly different spellings.
* Database changes need a manual or scheduled run; a table-update trigger or CDC feed would make them event-driven too.


## 12. Use of AI tools

AI assistance (Claude) was used for parts of the code and documentation. All prompts are listed in
[`PROMPTS.md`](PROMPTS.md).
