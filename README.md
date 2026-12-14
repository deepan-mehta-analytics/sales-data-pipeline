# 🛢️ Superstore Sales Data Pipeline

## ⚡ Quick Summary

A production-style sales data pipeline that turns a raw retail CSV into clean,
validated, analytics-ready tables, with quality gates at every step and the
same results queryable from DuckDB, a REST API and BigQuery.

### End-to-End ETL Pipeline with Medallion Architecture, DuckDB, Airflow, BigQuery & GitHub Actions CI/CD

#### 🛍️ The data

- 📄 **Real retail data** — the Kaggle Superstore dataset: **9,994 order lines**, **793 customers**, **1,894 products**, January 2014 – December 2017
- 🧪 **Honest labels** — the only synthetic rows come from a manual demo generator, and every one carries a `SIM` prefix

#### 🏗️ The pipeline

- 🥇 **Bronze → Silver → Gold medallion pipeline** with **automated quality checks before and after cleaning** (5 on raw data, 6 on cleaned data)
- 🧮 **13 derived feature columns** (margins, shipping days, profit tiers) and **5 Gold aggregation tables**, stored as Parquet and in DuckDB
- ⚡ **Runs end to end in about 617 ms** on the full dataset, with structured JSON logs at every stage
- 🔄 **Incremental load** — only orders newer than the stored watermark are processed; a failed run never skips or loses data

#### ☁️ Serving and infrastructure

- 🌐 **FastAPI query layer** over the Gold tables, published as Docker images to GitHub Container Registry on every release
- 🌬️ **Self-hosted Apache Airflow 3.3.0 DAG** — 8 pipeline stages plus a BigQuery sync as 9 independently retryable tasks
- ✅ **BigQuery sync live-verified (2026-08-10)** — all six tables loaded with row counts matching DuckDB exactly, partitioning and clustering confirmed
- 🧪 **160 tests** and a 70 % coverage floor, run by GitHub Actions on every push, plus a daily scheduled pipeline run

---

## 🏷️ Project Badges

[![CI](https://img.shields.io/github/actions/workflow/status/deepan-mehta-analytics/sales-data-pipeline/ci.yml?branch=main&style=for-the-badge&logo=githubactions&logoColor=white&label=CI)](https://github.com/deepan-mehta-analytics/sales-data-pipeline/actions/workflows/ci.yml)
[![Daily ETL](https://img.shields.io/github/actions/workflow/status/deepan-mehta-analytics/sales-data-pipeline/pipeline.yml?branch=main&style=for-the-badge&logo=githubactions&logoColor=white&label=Daily_ETL)](https://github.com/deepan-mehta-analytics/sales-data-pipeline/actions/workflows/pipeline.yml)
[![Coverage](https://img.shields.io/codecov/c/github/deepan-mehta-analytics/sales-data-pipeline?style=for-the-badge&logo=codecov&logoColor=white)](https://codecov.io/gh/deepan-mehta-analytics/sales-data-pipeline)
[![pytest](https://img.shields.io/badge/pytest-160_passing-0A9EDC?style=for-the-badge&logo=pytest&logoColor=white)](#-tests)
[![Release](https://img.shields.io/badge/Release-v1.2.2-success?style=for-the-badge&logo=github&logoColor=white)](https://github.com/deepan-mehta-analytics/sales-data-pipeline/releases/tag/v1.2.2)
[![Status](https://img.shields.io/badge/Status-v2.0_In_Progress-yellow?style=for-the-badge)](PROJECT-STATUS.md)
[![License: MIT](https://img.shields.io/badge/License-MIT-green?style=for-the-badge)](LICENSE)

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![pandas](https://img.shields.io/badge/pandas-%E2%89%A52.0-150458?style=for-the-badge&logo=pandas&logoColor=white)](https://pandas.pydata.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-OLAP-FFF000?style=for-the-badge&logo=duckdb&logoColor=black)](https://duckdb.org/)
[![Parquet](https://img.shields.io/badge/Storage-Parquet-50ABF1?style=for-the-badge&logo=apacheparquet&logoColor=white)](https://parquet.apache.org/)
[![Airflow](https://img.shields.io/badge/Airflow-3.3.0-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![BigQuery](https://img.shields.io/badge/BigQuery-Live--verified-669DF6?style=for-the-badge&logo=googlebigquery&logoColor=white)](docs/images/bigquery_row_counts.txt)
[![FastAPI](https://img.shields.io/badge/FastAPI-Query_API-009688?style=for-the-badge&logo=fastapi&logoColor=white)](#-query-the-api-v12)
[![Docker](https://img.shields.io/badge/Docker-Containerised-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![GHCR](https://img.shields.io/badge/GHCR-Images_Published-2496ED?style=for-the-badge&logo=github&logoColor=white)](https://github.com/deepan-mehta-analytics/sales-data-pipeline/pkgs/container/sales-data-pipeline)

---

## 📌 Project Overview

This project implements **a production-grade, end-to-end ETL pipeline** that
transforms raw sales data into validated, analytics-ready datasets using a
modern layered architecture. It uses the
[Kaggle Superstore Sales Dataset](https://www.kaggle.com/datasets/vivek468/superstore-dataset-final)
to demonstrate the core patterns used in modern data platforms.

### ✅ v1.0 — Medallion ETL core

- 🥉 **Bronze** — the raw CSV, ingested with enforced dtypes and schema validation, never modified
- 🥈 **Silver** — cleaned and enriched with **13 derived analytical columns** (34 columns in total)
- 🥇 **Gold** — **5 business-ready aggregation tables**, written as Parquet and loaded into DuckDB
- 🛡️ **Automated data-quality gates** — checks run before and after every transformation; a failed check can stop the run
- 🦆 **DuckDB analytical store** — a zero-infrastructure OLAP engine with full SQL
- ⚙️ **CI/CD via GitHub Actions** — lint, test and coverage on every push; a scheduled daily pipeline run
- 🐳 **Docker support** — multi-stage containerised pipeline execution

### ✅ v1.1 — Observability

- 📈 **Data profiling** — an HTML profiling report via ydata-profiling after each run (with a lightweight fallback)
- 🚨 **Drift detection** — key metrics compared against the previous run; a shift above 5 % logs a warning, never fails the run
- 📊 **Codecov** coverage tracking

### ✅ v1.2 — Serving

- 🌐 **REST query API** — FastAPI exposing all five Gold tables with typed Pydantic responses
- 📦 **GHCR Docker publishing** — pipeline and API images pushed to GitHub Container Registry on every version tag

### 🔄 v2.0 — Data infrastructure (in progress)

- 🌬️ **Self-hosted Airflow orchestration** ✅ — 8 pipeline stages plus the BigQuery sync (9 Airflow tasks) as independently retryable, independently observable tasks, alongside the scheduled CI run
- ☁️ **BigQuery sync** ✅ — Gold tables loaded from the Airflow DAG into a partitioned, clustered BigQuery store, live-verified with matching row counts
- 🔁 **Incremental load** ✅ — watermark-based delta detection on Order Date, insert-only `fact_sales`, with a `--full-refresh` fallback
- 🧾 **Experiment / run tracking** 🔜 — MLflow run tracking for pipeline executions and data-quality metrics

### 🔜 Planned

- 🧠 **v2.1 Customer Segmentation** — RFM, cohort analysis, K-Means
- 🔁 **v2.2 Retention Analytics** — churn classification, LTV correlation
- 📊 **v2.3 Analytics Dashboard** — Tableau / Streamlit
- 🤖 **v2.4 Conversational Analytics Agent** — a LangGraph text-to-SQL agent over the warehouse

---

## ⚙️ Tech Stack

| Layer | Tool | Purpose |
|---|---|---|
| 🐍 **Language** | ![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python&logoColor=white) | Pipeline implementation |
| 🐼 **Data processing** | ![pandas](https://img.shields.io/badge/pandas-%E2%89%A52.0-150458?style=flat-square&logo=pandas&logoColor=white) ![NumPy](https://img.shields.io/badge/NumPy-013243?style=flat-square&logo=numpy&logoColor=white) | DataFrame operations and vectorised transforms |
| 🗄️ **Storage format** | ![Parquet](https://img.shields.io/badge/Apache_Parquet-pyarrow-50ABF1?style=flat-square&logo=apacheparquet&logoColor=white) | Columnar storage for the Silver and Gold layers |
| 🦆 **Analytical DB** | ![DuckDB](https://img.shields.io/badge/DuckDB-FFF000?style=flat-square&logo=duckdb&logoColor=black) | Embedded OLAP engine for SQL querying |
| ☁️ **Cloud warehouse** | ![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?style=flat-square&logo=googlebigquery&logoColor=white) | Partitioned/clustered analytical store, synced from the Airflow DAG (v2.0) |
| 🌬️ **Orchestration** | ![Airflow](https://img.shields.io/badge/Airflow-3.3.0-017CEE?style=flat-square&logo=apacheairflow&logoColor=white) | Self-hosted DAG: 8 stages + BigQuery sync, 9 tasks, LocalExecutor (v2.0) |
| 🧾 **Config** | ![YAML](https://img.shields.io/badge/PyYAML-CB171E?style=flat-square&logo=yaml&logoColor=white) | Schema and pipeline configuration |
| 🌐 **Query API** | ![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=flat-square&logo=fastapi&logoColor=white) ![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?style=flat-square&logo=pydantic&logoColor=white) | REST layer over the DuckDB Gold tables with typed responses (v1.2) |
| 📈 **Profiling** | ![ydata-profiling](https://img.shields.io/badge/ydata--profiling-optional-6C757D?style=flat-square) | Interactive HTML profiling report (v1.1) |
| 🧪 **Testing** | ![pytest](https://img.shields.io/badge/pytest-160_tests-0A9EDC?style=flat-square&logo=pytest&logoColor=white) ![Codecov](https://img.shields.io/badge/Codecov-F01F7A?style=flat-square&logo=codecov&logoColor=white) | Unit and integration suite with a 70 % coverage floor |
| 🧹 **Code quality** | ![black](https://img.shields.io/badge/black-000000?style=flat-square) ![isort](https://img.shields.io/badge/isort-1674B1?style=flat-square) ![flake8](https://img.shields.io/badge/flake8-3776AB?style=flat-square) | Formatting, import sorting and linting, also as pre-commit hooks |
| ⚙️ **CI/CD** | ![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-ubuntu--26.04-2088FF?style=flat-square&logo=githubactions&logoColor=white) | Lint + tests on every push, daily pipeline run, image release on tags; runners pinned to an exact image |
| 🐳 **Containers** | ![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white) ![GHCR](https://img.shields.io/badge/GHCR-181717?style=flat-square&logo=github&logoColor=white) | Reproducible execution; versioned images on release tags |
| 📂 **Data** | ![Kaggle](https://img.shields.io/badge/Kaggle-Superstore-20BEFF?style=flat-square&logo=kaggle&logoColor=white) | 9,994 real order lines, 2014–2017 |

---

## 🎯 Business Problem

Retail organisations accumulate transactional sales data that is too large and
messy for manual analysis, yet too small to justify a cloud data warehouse on
its own.

> **How can we build a reliable, automated pipeline that transforms raw sales
> data into clean, queryable analytical tables — with data quality guarantees
> and zero manual intervention?**

---

## 🏗️ Architecture

```mermaid
flowchart LR
    CSV[("📄 Kaggle CSV<br/>9,994 order lines")]

    subgraph ETL["🏗️ Medallion pipeline (orchestration/pipeline.py)"]
        direction LR
        B[["🥉 Bronze<br/>extract + schema check"]]
        Q1{"🛡️ 5 quality checks"}
        S[["🥈 Silver<br/>clean + 13 features"]]
        Q2{"🛡️ 6 quality checks"}
        G[["🥇 Gold<br/>5 aggregation tables"]]
        OBS["📈 Drift detection<br/>+ profiling"]
        B --> Q1 --> S --> Q2 --> G --> OBS
    end

    CSV --> B
    G --> PQ[("Parquet<br/>Silver + Gold")]
    G --> DDB[("🦆 DuckDB<br/>fact_sales + 5 agg tables")]
    DDB --> API["🌐 FastAPI<br/>4 endpoints + /health"]
    AF["🌬️ Airflow DAG<br/>9 tasks"] -.->|runs the same stages| ETL
    G --> BQ[("☁️ BigQuery<br/>partitioned + clustered")]
    AF --> BQ
    API -.-> DASH["📊 Dashboard"]
    BQ -.-> SEG["🧠 Segmentation"]

    classDef done fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20
    classDef planned fill:#f5f5f5,stroke:#999,stroke-dasharray:4 3,color:#666
    class B,Q1,S,Q2,G,OBS,PQ,DDB,API,AF,BQ done
    class DASH,SEG planned
```

*Green is built and verified; dashed nodes are planned. The BigQuery sync runs only from the
self-hosted Airflow DAG, never from CI.*

| Layer | Location | Format | Description |
|---|---|---|---|
| 🟤 **Bronze** | `data/bronze/` | CSV | Raw, immutable source file from Kaggle |
| ⚪ **Silver** | `data/silver/` | Parquet | Cleaned + 13 derived feature columns |
| 🟡 **Gold** | `data/gold/` | Parquet | 5 business-ready aggregation tables |
| 🔵 **Analytical** | `database/` | DuckDB | SQL-queryable OLAP database |
| ☁️ **Cloud** | BigQuery `superstore_analytics` | Tables | `fact_sales` + 5 `agg_*` tables (v2.0, Airflow only) |

| Component | Module | Role |
|---|---|---|
| 📥 **Extract** | `src/extract/extractor.py` | CSV ingestion with dtypes and schema validation |
| 🛡️ **Quality** | `src/quality/validators.py` | Automated checks on raw and cleaned data |
| 🧽 **Clean** | `src/transform/cleaner.py` | Dates, whitespace, deduplication, type normalisation |
| 🧮 **Engineer** | `src/transform/feature_engineer.py` | 13 derived analytical columns |
| 📦 **Load** | `src/load/loader.py` | Silver + Gold Parquet, DuckDB tables, insert-only `fact_sales` |
| ☁️ **BigQuery sync** | `src/load/bigquery_loader.py` | Gold → BigQuery, partitioned and clustered (v2.0) |
| 🔖 **Watermark** | `src/utils/pipeline_state.py` | Incremental-load state in DuckDB (v2.0) |
| 🚨 **Drift + profiling** | `src/quality/drift_detector.py`, `profiler.py` | Observability after each run (v1.1) |
| ▶️ **Orchestrator** | `orchestration/pipeline.py` | DAG-style run with stage timing and quality gates |
| 🌬️ **Airflow DAG** | `dags/sales_pipeline_dag.py` | The same stages as 9 Airflow tasks (v2.0) |
| 🌐 **API** | `api/app.py` | FastAPI query layer (v1.2) |

More detail: [`docs/architecture.md`](docs/architecture.md) ·
[`docs/Bronze_Silver_Gold.md`](docs/Bronze_Silver_Gold.md) ·
[`docs/data_dictionary.md`](docs/data_dictionary.md)

---

## 📁 Repository Structure

```
sales-data-pipeline/
│
├── README.md
├── PROJECT-STATUS.md               ← Full status snapshot and versioned roadmap
├── CHANGELOG.md                    ← Release notes per version
│
├── .github/
│   └── workflows/
│       ├── ci.yml                  ← Lint + test on every push/PR, plus runner-pin guard
│       ├── pipeline.yml            ← Scheduled daily pipeline run
│       └── release.yml             ← v1.2: build + push Docker images to GHCR on version tags
│
├── api/                            ← v1.2: FastAPI query layer
│   ├── app.py                      ← 4 endpoints + /health
│   ├── database.py                 ← Read-only DuckDB connection dependency
│   └── models.py                   ← Pydantic v2 response schemas
│
├── config/
│   ├── config.yaml                 ← Paths, encoding, quality thresholds
│   └── schema.yaml                 ← Column types, nullability, allowed values
│
├── credentials/                    ← v2.0: GCP service-account key drop-point (gitignored)
│
├── data/
│   ├── bronze/                     ← Place Kaggle CSV here
│   ├── silver/                     ← Cleaned Parquet (pipeline output)
│   ├── gold/                       ← Aggregation Parquets (pipeline output)
│   └── airflow_tmp/                ← v2.0: gitignored DAG-run scratch Parquet hand-offs
│
├── database/
│   └── superstore.duckdb           ← OLAP database (pipeline output)
│
├── dags/
│   ├── sales_pipeline_dag.py       ← v2.0: Airflow DAG — 8 pipeline stages + BigQuery sync (9 tasks)
│   └── path_utils.py               ← v2.0: airflow-independent run_id sanitization/containment
│
├── docs/
│   ├── architecture.md             ← Pipeline diagram + design decisions
│   ├── Bronze_Silver_Gold.md       ← Medallion layers mapped to actual modules/files
│   ├── data_dictionary.md          ← All 34 columns documented
│   └── images/                     ← Run evidence: screenshots + BigQuery row counts
│
├── logs/
│   └── pipeline.log                ← JSON-structured run log
│
├── notebooks/
│   └── eda.ipynb                   ← Exploratory data analysis
│
├── orchestration/
│   └── pipeline.py                 ← DAG-style orchestrator
│
├── src/
│   ├── extract/
│   │   └── extractor.py            ← Bronze: CSV ingestion + schema validation
│   ├── transform/
│   │   ├── cleaner.py              ← Silver: cleaning + type normalisation
│   │   └── feature_engineer.py     ← Silver: 13 derived analytical columns
│   ├── load/
│   │   ├── loader.py               ← Gold: Parquet export + DuckDB load
│   │   └── bigquery_loader.py      ← v2.0: Gold → BigQuery sync (partitioned/clustered)
│   ├── quality/
│   │   ├── validators.py           ← Automated data quality checks
│   │   ├── profiler.py             ← v1.1: HTML data-profiling report generator
│   │   └── drift_detector.py       ← v1.1: Statistical drift detection vs prior run
│   └── utils/
│       ├── logger.py               ← Centralised JSON-structured logger
│       └── pipeline_state.py       ← v2.0: watermark storage for incremental load
│
├── reports/                        ← Generated profiling HTML reports (gitignored)
│
├── scripts/
│   └── simulate_new_orders.py      ← v2.0: synthetic new-order generator (demo/testing only)
│
├── tests/
│   ├── conftest.py                 ← Shared pytest fixtures
│   ├── unit/                       ← Fast, isolated unit tests (132 cases)
│   └── integration/                ← End-to-end pipeline, API smoke and incremental-load tests (28 cases)
│
├── Dockerfile                      ← Multi-stage container build (incl. v2.0 airflow-runtime stage)
├── docker-compose.yml              ← Local containerised execution + v2.0 Airflow services
├── .env.example                    ← v2.0: Airflow local-dev + GCP/BigQuery env template
├── Makefile                        ← Developer convenience commands
├── pyproject.toml                  ← Packaging + tool configuration
├── requirements.txt                ← Production dependencies
├── requirements-dev.txt            ← Testing + linting dependencies
├── requirements-api.txt            ← v1.2: FastAPI dependencies
├── requirements-gcp.txt            ← v2.0: BigQuery client dependencies
└── requirements-profiling.txt      ← v1.1: Optional ydata-profiling dependency
```

---

## ▶️ How to Run

### 💻 Option 1: Local (recommended for development)

#### 1. Clone the repository

```bash
git clone https://github.com/deepan-mehta-analytics/sales-data-pipeline.git
cd sales-data-pipeline
```

#### 2. Create and activate a virtual environment

```bash
# Windows
python -m venv .venv
.venv\Scripts\activate

# macOS / Linux
python -m venv .venv
source .venv/bin/activate
```

#### 3. Install dependencies

```bash
make install
# or manually:
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

#### 4. Download the dataset from Kaggle

Download [Sample - Superstore.csv](https://www.kaggle.com/datasets/vivek468/superstore-dataset-final) and rename/place it at:

```
data/bronze/sales_data.csv
```

#### 5. Run the pipeline

```bash
make run
# or:
python orchestration/pipeline.py
```

#### 6. Query the results

```python
import duckdb

con = duckdb.connect("database/superstore.duckdb")

# Top regions by profit
con.execute("""
    SELECT Region, ROUND(total_profit, 2) AS profit
    FROM   agg_sales_by_region
    ORDER  BY total_profit DESC
""").fetchdf()
```

### 🐳 Option 2: Docker

```bash
# 1. Place the dataset at data/bronze/sales_data.csv, then build and run
docker compose up --build

# 2. Run tests inside the container
docker compose run pipeline make test
```

Pipeline outputs are volume-mounted to your local `data/`, `database/` and
`logs/` directories and persist after the container exits.

### ⚙️ Option 3: GitHub Actions (CI/CD)

The pipeline runs automatically on a **daily schedule** via
`.github/workflows/pipeline.yml`. To trigger it manually: **Actions** →
**Pipeline — Daily ETL Run** → **Run workflow**. Gold Parquet outputs and the
pipeline log are uploaded as **build artefacts** after each successful run.

### 🌬️ Option 4: Airflow (v2.0)

The pipeline can also run as a self-hosted Apache Airflow 3.x DAG — each stage
becomes an independently retryable, independently observable task instead of
one long script. This runs alongside (not instead of) the daily GitHub Actions
run.

```bash
# One-time setup
cp .env.example .env
make airflow-init

# Start Airflow (apiserver + scheduler + dag-processor)
make airflow-up
```

Open **http://localhost:8080** (`airflow` / `airflow`) and trigger
`sales_pipeline_dag`, or via CLI:

```bash
docker compose exec airflow-apiserver airflow dags trigger sales_pipeline_dag
```

Stop Airflow with `make airflow-down` — the pipeline/API services are unaffected.

---

## 🌐 Query the API *(v1.2)*

After running the pipeline to generate the DuckDB database, start the FastAPI query layer:

```bash
# Install API dependencies and start the server
make api
# or manually:
pip install -r requirements-api.txt
uvicorn api.app:app --host 0.0.0.0 --port 8000 --reload
```

Interactive docs (Swagger UI) are at **http://localhost:8000/docs**.

| Method | Path | Description | Source Table |
|---|---|---|---|
| `GET` | `/health` | Liveness check | — |
| `GET` | `/sales/regions` | Regional KPIs ordered by revenue | `agg_sales_by_region` |
| `GET` | `/sales/trends` | Monthly time-series; filter with `?year=2017` | `agg_monthly_trends` |
| `GET` | `/products/top` | Top-N products by revenue; control with `?limit=N` (default 10, max 100) | `agg_product_performance` |
| `GET` | `/segments` | Customer segment KPIs | `agg_customer_segments` |

```bash
curl http://localhost:8000/sales/regions                  # Regional sales performance
curl "http://localhost:8000/sales/trends?year=2017"       # Monthly trends for 2017 only
curl "http://localhost:8000/products/top?limit=5"         # Top 5 products by revenue
curl http://localhost:8000/segments                       # Customer segment breakdown
```

**Sample response — `/sales/regions`**

```json
[
  {"region": "West",    "total_sales": 725457.82, "total_profit":  108418.45, "total_orders": 3203, "avg_discount": 0.1440, "avg_profit_margin":  21.95},
  {"region": "East",    "total_sales": 678781.24, "total_profit":   91522.78, "total_orders": 2848, "avg_discount": 0.1535, "avg_profit_margin":  20.14},
  {"region": "Central", "total_sales": 501239.89, "total_profit":  -52196.38, "total_orders": 2323, "avg_discount": 0.2219, "avg_profit_margin": -10.41},
  {"region": "South",   "total_sales": 391721.91, "total_profit":   46749.43, "total_orders": 1615, "avg_discount": 0.1463, "avg_profit_margin":  16.82}
]
```

**Via Docker, or pull the published images:**

```bash
docker compose run pipeline          # Step 1: run the ETL pipeline to build the DuckDB store
docker compose up api                # Step 2: start the API (mounts the same DuckDB volume)

docker pull ghcr.io/deepan-mehta-analytics/sales-data-pipeline:latest       # Pipeline image
docker pull ghcr.io/deepan-mehta-analytics/sales-data-pipeline-api:latest   # API image
```

---

## ☁️ BigQuery Sync *(v2.0)*

The `load_bigquery` DAG task syncs the Gold-layer tables into a dedicated
BigQuery project (`sales-data-pipeline-dm`) after every DAG run — a
partitioned/clustered cloud analytical store alongside the local DuckDB store,
not a replacement for it. Six tables: `fact_sales` (monthly partitioned on
`order_date`, clustered on `region`/`category`) plus the five `agg_*`
aggregation tables, full truncate-and-reload each run.

This only runs from the self-hosted Airflow DAG — `orchestration/pipeline.py`
and the daily GitHub Actions run never touch BigQuery, so no GCP credential
lives in this repo's CI. Local setup needs a one-time GCP service-account key
(see `.env.example`).

```bash
bq query --use_legacy_sql=false \
  'SELECT region, ROUND(SUM(sales),0) AS total_sales
   FROM `sales-data-pipeline-dm.superstore_analytics.fact_sales`
   GROUP BY region ORDER BY total_sales DESC'
```

---

## 🔄 Incremental Load *(v2.0)*

Every pipeline run — local, Docker, CI or Airflow — runs quality checks,
cleaning and feature engineering only on order rows that are new since the last
successful run, instead of re-processing the entire dataset every time.

- 🔖 **Watermark** — the latest `Order Date` already processed, stored in a `pipeline_state` table inside `database/superstore.duckdb`
- ✅ **Advances only on success** — a failed run never loses or skips data
- 📥 **Insert-only fact table** — `fact_sales` gains only new rows, deduplicated on `Row ID`
- 🥇 **Gold stays complete** — aggregation tables and the Silver/Gold Parquet files always reflect the full accumulated dataset

```bash
python orchestration/pipeline.py                  # Normal run — incremental after the first time
python orchestration/pipeline.py --full-refresh   # Force a full reload (schema change, corrupted state, clean demo reset)
```

### 🧪 Demo: simulating new orders

The source dataset is a static one-time Kaggle download, so there's no live
feed of new orders. A small synthetic generator (`scripts/simulate_new_orders.py`,
Faker-based) appends realistic, schema-valid new orders to
`data/bronze/sales_data.csv` on demand — every generated row's
`Customer ID`/`Order ID` carries a `SIM` prefix so it's never confusable with
the real historical data.

```bash
make simulate-new-orders           # Appends 25 synthetic orders dated today
python orchestration/pipeline.py   # Incremental run picks up just those 25
```

This is a manual, local-only demo tool — it is never run automatically in CI or
the Airflow DAG (GitHub Actions runners are ephemeral, so real automation would
need bot-committed state that wasn't judged worth the added complexity for a
portfolio demo feature).

---

## 🧪 Tests

```bash
make test        # All tests with coverage report
make test-unit   # Unit tests only (fast — no I/O)
make test-int    # Pipeline integration tests only (full pipeline run)
make test-api    # API smoke tests only (no real DuckDB required)
make lint        # black + isort + flake8 checks without modifying files
make format      # Auto-format all code
```

**160 tests: 132 unit + 28 integration**, with a 70 % coverage floor enforced in
`pyproject.toml`. Pre-commit hooks run black, isort and flake8 before every
commit after `make install`.

| File | Type | Tests | What it covers |
|---|---|---|---|
| `test_cleaner.py` | Unit | 23 | Cleaning and type normalisation |
| `test_feature_engineer.py` | Unit | 22 | The 13 derived columns |
| `test_extractor.py` | Unit | 21 | CSV ingestion, schema checks, incremental `since` filters |
| `test_validators.py` | Unit | 20 | Every data-quality check |
| `test_bigquery_loader.py` | Unit | 17 | Gold → BigQuery sync (v2.0) |
| `test_simulate_new_orders.py` | Unit | 9 | The synthetic new-order generator (v2.0) |
| `test_path_utils.py` | Unit | 7 | Airflow `run_id` sanitisation and containment (v2.0) |
| `test_loader.py` | Unit | 7 | Incremental load logic (v2.0) |
| `test_pipeline_state.py` | Unit | 6 | Watermark storage (v2.0) |
| `test_api.py` | Integration | 15 | FastAPI endpoints, filters and limits |
| `test_pipeline.py` | Integration | 12 | Full end-to-end pipeline |
| `test_incremental_load.py` | Integration | 1 | End-to-end incremental load scenario |

---

## 📊 Results / Performance

### ✅ Pipeline run on the full dataset

![Pipeline successful run](docs/images/pipeline_run.png)

| Stage | Outcome |
|---|---|
| 📥 Extract | ✅ CSV ingested, schema validated |
| 🛡️ Quality check (raw) | ✅ 5/5 checks passed |
| 🧽 Clean | ✅ Dates parsed, whitespace stripped, categoricals normalised, duplicates removed |
| 🛡️ Quality check (cleaned) | ✅ 6/6 checks passed (incl. `ship_after_order`) |
| 🧮 Feature engineer | ✅ 13 derived columns added (time, financial, categorical) |
| 📦 Load | ✅ Silver + 5 Gold Parquets written, DuckDB populated |
| 🚨 Drift detection *(v1.1)* | ✅ 0 findings on the stable dataset |
| 📈 Profiling *(v1.1)* | ✅ HTML report written to `reports/` |
| ⏱️ **Total runtime** | **~617 ms** |

Every run is logged as structured JSON to `logs/pipeline.log` for downstream
ingestion into any observability platform (Elastic, Datadog, CloudWatch, Splunk).

### 🦆 Gold layer — live query results

```sql
SELECT Region,
       ROUND(total_sales,  0) AS total_sales,
       ROUND(total_profit, 0) AS total_profit,
       total_orders,
       ROUND(avg_profit_margin, 2) AS margin_pct
FROM   agg_sales_by_region
ORDER  BY total_sales DESC;
```

![DuckDB query result — sales by region](docs/images/duckdb_query_result.png)

💡 **Key insight surfaced by the pipeline:** the **Central region is operating at
a net loss** (-10.41 % margin) despite generating $501K in revenue — a business
problem worth investigating. **West** leads both revenue and profitability at a
healthy 21.95 % margin.

| Gold table | Rows | Key metrics |
|---|---|---|
| `agg_sales_by_region` | 4 | total_sales, total_profit, avg_profit_margin |
| `agg_sales_by_category` | 17 | total_sales, total_profit, avg_discount |
| `agg_customer_segments` | 3 | total_customers, avg_order_value |
| `agg_monthly_trends` | 48 | total_sales, total_orders (monthly time series) |
| `agg_product_performance` | 1,894 | total_sales, total_profit per SKU |

### 🌬️ Airflow DAG run (v2.0)

![Airflow DAG graph view](docs/images/airflow_dag_graph.png)

![Airflow successful run](docs/images/airflow_run_success.png)

Both screenshots are from a 2026-08-09 run, captured before the BigQuery sync
landed, so they show the 8 pipeline-stage tasks only. The DAG now runs
**9 tasks** — `load_bigquery_task` was added downstream of `load_task`.

### ☁️ BigQuery live verification (2026-08-10)

A real Airflow DAG run against the real `sales-data-pipeline-dm` project
loaded all six tables with **row counts matching the DuckDB baselines exactly**,
and confirmed `fact_sales` partitioning (`order_date`, MONTH) and clustering
(`region`, `category`) landed as designed. Captured `bq query` / `bq show`
evidence: [`docs/images/bigquery_row_counts.txt`](docs/images/bigquery_row_counts.txt).

### 📈 Observability

| Drift metric | Signal |
|---|---|
| `row_count`, `column_count` | Unexpected volume or schema change vs the last run |
| `Sales` / `Profit` / `Discount` mean, std, null rate | Revenue, profitability and discount-policy shifts |
| `unique_customers` / `unique_products` / `unique_regions` | Customer base or catalogue change |

Any metric whose relative change exceeds the threshold (default **5 %**,
`pipeline.drift_threshold` in `config.yaml`) emits a `WARNING` log; drift never
fails the pipeline.

```bash
pip install -r requirements-profiling.txt   # once: the optional ydata-profiling dependency
make run                                    # → reports/profile_YYYYMMDD_HHMMSS.html
```

The profiling report shows column statistics, distribution histograms,
correlations and missing-value patterns in one self-contained HTML file. Without
`ydata-profiling` the profiler falls back to a lightweight `pandas.describe()`
page, so a missing dependency never fails the pipeline; in CI the report is
uploaded as an artefact after each daily run.

---

## ⚠️ Known Limitations

- **The source data is static** (Kaggle, 2014–2017): there is no live order feed, so new orders for the incremental load come only from the manual `SIM`-prefixed generator
- **BigQuery is synced only from the self-hosted Airflow DAG** on a local machine, with a local service-account key; CI and the daily run never write to BigQuery
- **The Airflow screenshots predate the BigQuery task**: they show 8 of today's 9 tasks; the 9th is evidenced by the row-count file instead
- **MLflow run tracking is not on `main` yet**: it is built on a separate branch and not merged, so nothing here claims it
- **Dependencies use lower bounds only** (for example `duckdb>=0.10.0`), so a new major release can break CI; DuckDB 2.0 did on 2026-11-03 and was fixed the same day
- **The release workflow has not yet run on `ubuntu-26.04`**: it only runs on a version tag, so the next release is its first run on that image

---

## 🔜 Roadmap

| Version | Theme | Status |
|---|---|---|
| **v1.0.0** | MVP — full medallion ETL, DuckDB, CI/CD, Docker, 90 tests | ✅ Released |
| **v1.1.0** | Observability — Codecov, ydata-profiling HTML report, drift detection | ✅ Released |
| **v1.2.2** | Query API — FastAPI layer + GHCR Docker publishing | ✅ Released |
| **v2.0.0** | Data Infrastructure — Airflow DAG ✅, BigQuery store ✅, Incremental load ✅ (live-verified), MLflow 🔜 | 🔄 In Progress |
| **v2.1.0** | Customer Segmentation — RFM, cohort analysis, K-Means | 📋 Backlog |
| **v2.2.0** | Retention Analytics — churn classification, LTV correlation | 📋 Backlog |
| **v2.3.0** | Analytics Dashboard — Tableau / Streamlit | 📋 Backlog |
| **v2.4.0** | Conversational Analytics Agent — LangGraph text-to-SQL agent over the warehouse | 📋 Backlog |

See [PROJECT-STATUS.md](PROJECT-STATUS.md) for full roadmap detail.

### 🗺️ Architecture & Roadmap Diagram

```mermaid
flowchart TD
    subgraph Sources["📥 Data Sources"]
        S1["CRM"] & S2["POS / Transactions"] & S3["Web Analytics"]
    end

    subgraph ETL["🏗️ Medallion ETL  ✅  Built — Python · Pandas · Pydantic"]
        B["🥉 Bronze — Ingest + schema validation"]
        C["🥈 Silver — Clean · Dedup · Feature engineering"]
        D["🥇 Gold — Star schema · AOV · CLV pre-aggregated"]
    end

    subgraph Infra["⚙️ Data Infrastructure  🔄  In Progress — Airflow ✅ · BigQuery ✅ · Incremental load ✅ · MLflow 🔜"]
        ORC["Apache Airflow ✅<br/>Self-hosted DAG · 9 tasks · Docker Compose"]
        WH["BigQuery ✅<br/>Partitioned · Clustered · Live-verified"]
    end

    subgraph Seg["🧠 Customer Segmentation  🔜  Planned — scikit-learn · Databricks"]
        E["RFM Analysis<br/>Recency · Frequency · Monetary"]
        F["Cohort Analysis<br/>Signup cohorts · Engagement lifecycle"]
        G["K-Means Clustering<br/>Unsupervised persona discovery"]
    end

    subgraph Ret["🔁 Retention Analytics  🔜  Planned — scikit-learn · Databricks"]
        H["Churn Classification<br/>At-risk flagging · Re-engagement triggers"]
        I["LTV Correlation<br/>High-value segment identification"]
    end

    subgraph Serving["⚡ Serving Layer  ✅  Built — FastAPI · DuckDB · Docker"]
        J["🦆 DuckDB — In-process analytics"]
        K["FastAPI REST API"]
    end

    subgraph Dash["📊 Analytics Dashboard  🔜  Planned — Tableau · Streamlit"]
        L["KPI tracking · Segment views<br/>Retention curves · LTV by cohort"]
    end

    subgraph Agent["🤖 Conversational Analytics Agent  🔜  Planned — LangGraph · Claude Sonnet 5"]
        M["Text-to-SQL Tool-Calling Agent<br/>Natural-language queries over the warehouse"]
    end

    Sources --> B
    B --> C
    C --> D
    D --> ORC
    ORC --> WH
    D --> J
    WH --> E
    WH --> F
    E --> G
    G --> H
    F --> H
    H --> I
    J --> K
    I --> K
    K --> L
    L --> M
```

> The same diagram also appeared on the
> [`deepan-mehta-analytics` profile README](https://github.com/deepan-mehta-analytics/deepan-mehta-analytics); the profile now shows the diagram of whichever project is listed first there, so this copy is the one to keep current.

---

## 📂 Dataset

**Source:** [Kaggle — Superstore Dataset (vivek468)](https://www.kaggle.com/datasets/vivek468/superstore-dataset-final)

| Property | Value |
|---|---|
| Order lines | 9,994 · 21 base columns · 13 derived feature columns |
| Orders | 5,009 |
| Date range | January 2014 – December 2017 |
| Customers / products | 793 unique customers · 1,894 unique products |
| Categories | Furniture, Office Supplies, Technology |
| US regions | East, West, Central, South |

Full column reference: [`docs/data_dictionary.md`](docs/data_dictionary.md).

---

## 📜 License

Released under the **MIT License** — see [`LICENSE`](LICENSE). You are free to
use, copy, modify and distribute this project for any purpose, provided the
original copyright notice is retained.

Copyright © 2024–2026 Deepan Mehta

---

## 👤 Author

**Deepan Mehta**

- Data Analytics → Data Engineering → AI/ML Engineering
- Focused on building end-to-end data systems combining analytics, automation, and deployment
- Experience in ETL pipelines, predictive modelling, and analytical databases

🔗 GitHub: [deepan-mehta-analytics](https://github.com/deepan-mehta-analytics)
