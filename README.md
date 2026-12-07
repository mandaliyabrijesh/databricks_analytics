# Databricks Analytics: dbt Medallion Pipeline (Bronze → Silver → Gold)

An analytics-engineering project that uses **dbt Core** to transform retail data inside **Databricks** (Delta Lake / Unity Catalog), following the **Medallion Architecture**. Raw tables are exposed as **Bronze** models, joined and aggregated into **Silver**, and curated into **Gold** with a **Slowly Changing Dimension (SCD Type 2)** snapshot that keeps full history.

![dbt](https://img.shields.io/badge/dbt--core-%E2%89%A51.12.8-FF694B)
![Databricks](https://img.shields.io/badge/dbt--databricks-%E2%89%A51.10.9-FF3621)
![Python](https://img.shields.io/badge/python-3.12-blue)
![uv](https://img.shields.io/badge/package%20manager-uv-purple)

---

## Table of contents

1. [Project overview](#1-project-overview)
2. [Architecture](#2-architecture)
3. [Tech stack](#3-tech-stack)
4. [Repository structure](#4-repository-structure)
5. [What is included](#5-what-is-included)
6. [How it works (layer by layer)](#6-how-it-works-layer-by-layer)
7. [Setup](#7-setup)
8. [How to run](#8-how-to-run)
9. [Data quality and testing](#9-data-quality-and-testing)
10. [Gold layer output](#10-gold-layer-output)
11. [Design decisions](#11-design-decisions)

---

## 1. Project overview

The goal is a maintainable, version-controlled transformation layer on top of Databricks. Instead of ad-hoc notebooks, every transformation is a SQL model with dependencies managed by dbt (`ref()` / `source()`), tested automatically, and documented through dbt's lineage graph.

**Business domain:** a retail chain (stores such as *MegaMart Manhattan, Brooklyn, Austin, San Jose, Toronto*) with a star schema of sales and returns facts plus customer, product, store and date dimensions, and a separate `items` table whose history is tracked over time.

**What the pipeline produces**

| Output | Layer | Description |
|---|---|---|
| `bronze_*` (6 models) | Bronze | One-to-one models over the raw source tables |
| `silver_salesinfo` | Silver | Sales joined to product and customer, aggregated to total sales and revenue by product category and customer gender |
| `source_gold_items` | Gold | De-duplicated `items` (latest record per `id`) |
| `gold_items` | Gold | SCD Type 2 snapshot of items, with validity dates for every version of a record |

---

## 2. Architecture

```mermaid
flowchart LR
    subgraph SRC["Databricks: source schema (raw tables)"]
        FS[fact_sales]
        FR[fact_returns]
        DC[dim_customer]
        DP[dim_product]
        DD[dim_date]
        DS[dim_store]
        IT[items]
    end

    subgraph BRONZE["bronze schema"]
        BS[bronze_sales]
        BR[bronze_returns]
        BC[bronze_customers]
        BP[bronze_product]
        BD[bronze_date]
        BST[bronze_store]
        LK[(lookup seed)]
    end

    subgraph SILVER["silver schema"]
        SS[silver_salesinfo]
    end

    subgraph GOLD["gold schema"]
        SG[source_gold_items]
        GI[[gold_items snapshot - SCD2]]
    end

    FS --> BS --> SS
    FR --> BR
    DC --> BC --> SS
    DP --> BP --> SS
    DD --> BD
    DS --> BST
    IT --> SG --> GI
```

- **Source:** raw tables already loaded in the `source` schema of a Databricks catalog (declared in `sources.yml`). The catalog is read from the dbt target (`target.catalog`), so the same code runs against dev and prod catalogs.
- **Bronze:** raw data exposed through dbt with no business logic, plus tests on key columns.
- **Silver:** joins and calculations (`unit_price × quantity`), then aggregation.
- **Gold:** curated, history-aware data (de-duplication plus an SCD2 snapshot).

---

## 3. Tech stack

| Component | Purpose |
|---|---|
| **Databricks** (Delta Lake, SQL Warehouse or cluster, Unity Catalog) | Data warehouse / lakehouse where all layers are stored |
| **dbt Core** (`dbt-core >= 1.12.8`) | Transformation, testing, documentation, lineage |
| **dbt-databricks** (`>= 1.10.9`) | dbt adapter for Databricks |
| **SQL + Jinja** | Models, macros, tests, analyses |
| **Python 3.12 + uv** | Environment and dependency management (`pyproject.toml`, `uv.lock`) |
| **Git / GitHub** | Version control |

---

## 4. Repository structure

```
databricks_analytics/
├── pyproject.toml                 # Python deps: dbt-core, dbt-databricks
├── uv.lock                        # Locked dependency versions
├── .python-version                # Python 3.12
├── src/databricks_analytics/      # Python package scaffold
└── dbt_analytics/                 # ← the dbt project
    ├── dbt_project.yml            # Layer config: materialization + target schema per layer
    ├── models/
    │   ├── source/sources.yml     # Declares the 7 raw source tables
    │   ├── bronze/
    │   │   ├── bronze_customers.sql
    │   │   ├── bronze_date.sql
    │   │   ├── bronze_product.sql
    │   │   ├── bronze_returns.sql
    │   │   ├── bronze_sales.sql
    │   │   ├── bronze_store.sql
    │   │   └── properties.yml     # Tests + per-model config overrides
    │   ├── silver/
    │   │   └── silver_salesinfo.sql
    │   └── gold/
    │       └── source_gold_items.sql
    ├── snapshots/gold_items.yml   # SCD Type 2 snapshot
    ├── seeds/lookup.csv           # Small static customer lookup (loaded to bronze)
    ├── macros/
    │   ├── generate_schema.sql    # Custom schema-naming macro
    │   └── multiply.sql           # Example reusable macro
    ├── tests/
    │   ├── generic/generic_non_negative.sql   # Custom reusable (generic) test
    │   └── non_negative_test.sql              # Singular test
    └── analyses/                  # Jinja / macro experiments (compiled, not materialized)
```

---

## 5. What is included

| Feature | Where | Notes |
|---|---|---|
| Source declarations | `models/source/sources.yml` | 7 tables; catalog resolved via `{{ target.catalog }}` |
| Bronze models | `models/bronze/` | 6 models over `fact_sales`, `fact_returns`, `dim_customer`, `dim_product`, `dim_date`, `dim_store` |
| Silver model | `models/silver/silver_salesinfo.sql` | CTE-based, multi-table join, aggregation |
| Gold model | `models/gold/source_gold_items.sql` | `ROW_NUMBER()` de-duplication |
| **SCD Type 2 snapshot** | `snapshots/gold_items.yml` | `timestamp` strategy on `updateDate`, current rows end at `9999-12-31` |
| Layer-level configuration | `dbt_project.yml` | Each layer is built as a `table` into its own schema |
| Per-model override | `models/bronze/properties.yml` | `bronze_date` and `bronze_product` are materialized as **views** |
| Custom schema macro | `macros/generate_schema.sql` | Uses the exact schema name (`bronze`, `silver`, `gold`) instead of dbt's default `<target_schema>_<custom_schema>` |
| Reusable macro | `macros/multiply.sql` | Demonstrated in `analyses/query_macro.sql` |
| Seed | `seeds/lookup.csv` | 3-row customer lookup, loaded into the `bronze` schema |
| Built-in tests | `properties.yml` | `unique`, `not_null`, `accepted_values` |
| Custom generic test | `tests/generic/generic_non_negative.sql` | Reusable `generic_non_negative` test applied to `gross_amount` |
| Singular test | `tests/non_negative_test.sql` | Standalone SQL assertion on `bronze_sales` |
| Test severities | `properties.yml` | `accepted_values` checks on store name and country use `severity: WARN` |
| Analyses | `analyses/` | Jinja loops, variables and macro calls for experimentation |

---

## 6. How it works (layer by layer)

### Source
`sources.yml` registers the raw Databricks tables under the source name `source`, in the `source` schema of the catalog defined by the active dbt target. Models never hard-code table names; they use `{{ source('source', 'fact_sales') }}`, which lets dbt build the lineage graph.

### Bronze: raw data, as is
Each bronze model is a simple `SELECT * FROM {{ source(...) }}`. No business logic is applied here; the aim is to have a stable, dbt-managed copy of the raw data that downstream models reference through `ref()`.

By default every bronze model is a **table** in the `bronze` schema. `bronze_date` and `bronze_product` are overridden to **views** in `properties.yml` (cheap, always up to date, since they are small dimensions).

Tests on bronze:
- `bronze_sales.sales_id`: `unique`, `not_null`
- `bronze_sales.gross_amount`: custom `generic_non_negative`
- `bronze_store.store_sk`: `unique`, `not_null`
- `bronze_store.store_name` / `country`: `accepted_values` (severity `WARN`)

### Silver: joined and aggregated
`silver_salesinfo` is written as a chain of CTEs:

1. **sales**: selects sales columns and computes `total_amount = unit_price × quantity` (both cast to `DOUBLE`).
2. **products**: `product_sk`, `category`.
3. **customers**: `customer_sk`, `gender`.
4. **joined_query**: `LEFT JOIN`s sales to products and customers on their surrogate keys.
5. **Final select**: groups by `category` and `gender` and returns `total_sales` (count of sales) and `total_revenue` (sum of `total_amount`), ordered by `total_sales` descending.

The result answers questions such as *"Which product categories generate the most sales and revenue for each gender segment?"*

### Gold: curated and historical
Gold contains two objects that work together:

1. **`source_gold_items`** reads the raw `items` table and keeps only the **latest row per `id`** using
   `ROW_NUMBER() OVER (PARTITION BY id ORDER BY updateDate DESC)`.
2. **`gold_items` (snapshot)** tracks changes over time with SCD Type 2:
   - `unique_key: id`
   - `strategy: timestamp`, `updated_at: updateDate`
   - `dbt_valid_to_current: to_date('9999-12-31')`: the currently active version of a record has `dbt_valid_to = 9999-12-31` instead of `NULL`, which makes point-in-time joins easier.

When an item changes (for example, its category) and the source's `updateDate` moves forward, `dbt snapshot` closes the old row (sets `dbt_valid_to`) and inserts a new current row. Nothing is overwritten, so history is preserved.

Snapshot output columns: `id`, `name`, `category`, `updateDate` plus dbt's metadata columns `dbt_scd_id`, `dbt_updated_at`, `dbt_valid_from`, `dbt_valid_to`.

### Custom schema macro
By default dbt builds `<target_schema>_<custom_schema>` (for example `dev_silver`). `generate_schema_name` overrides this so models land in exactly `bronze`, `silver` and `gold`, which keeps the medallion layers clean in Unity Catalog.

---

## 7. Setup

### Prerequisites
- A Databricks workspace with a SQL Warehouse (or cluster) and a personal access token
- A catalog containing a `source` schema with the 7 raw tables
- Permission to create schemas (`bronze`, `silver`, `gold`) in that catalog
- Python 3.12 and [uv](https://docs.astral.sh/uv/)

### Install

```bash
git clone https://github.com/mandaliyabrijesh/databricks_analytics.git
cd databricks_analytics

# create the virtual environment and install dbt-core + dbt-databricks
uv sync
source .venv/bin/activate        # Windows: .venv\Scripts\activate
```

### Configure the Databricks connection
`profiles.yml` is intentionally git-ignored so credentials are never committed. Create `~/.dbt/profiles.yml`:

```yaml
dbt_analytics:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: <your_catalog>             # used by sources via {{ target.catalog }}
      schema: default                     # fallback schema (layers override it)
      host: <workspace>.cloud.databricks.com
      http_path: /sql/1.0/warehouses/<warehouse_id>
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      threads: 4
```

```bash
export DATABRICKS_TOKEN=<your_personal_access_token>
cd dbt_analytics
dbt debug          # verifies the connection and project configuration
```

---

## 8. How to run

Run all commands from the `dbt_analytics/` folder.

### Run everything

```bash
dbt build          # seeds + models + snapshots + tests, in dependency (DAG) order
```

Or step by step:

```bash
dbt seed           # load seeds/lookup.csv
dbt run            # build all bronze, silver, gold models
dbt snapshot       # build / update the SCD2 snapshot gold_items
dbt test           # run all data tests
```

### Run a specific layer

```bash
dbt run --select path:models/bronze
dbt run --select path:models/silver
dbt run --select path:models/gold
```

### Run specific models and their lineage

```bash
dbt run  --select silver_salesinfo             # a single model
dbt run  --select +silver_salesinfo            # the model and everything upstream of it
dbt run  --select bronze_sales+                # the model and everything downstream
dbt build --select +gold_items                 # source_gold_items + the snapshot, with tests
dbt run  --exclude path:models/gold            # everything except gold
dbt run  --full-refresh                        # rebuild tables from scratch
```

### Run specific tests

```bash
dbt test --select bronze_sales                 # all tests on one model
dbt test --select path:models/bronze           # all bronze tests
dbt test --select test_type:generic            # generic tests only (incl. generic_non_negative)
dbt test --select test_type:singular           # singular tests only (non_negative_test)
dbt test --select non_negative_test            # one named test
```

### Snapshot, seeds, analyses

```bash
dbt snapshot --select gold_items               # update SCD2 history
dbt seed --select lookup                       # load one seed
dbt compile --select query_macro               # compile an analysis (output in target/compiled/)
dbt ls --resource-type model                   # list what dbt sees
```

### Inspect results and docs

```bash
dbt show --select silver_salesinfo             # preview query results in the terminal
dbt docs generate && dbt docs serve            # browse lineage graph and column docs locally
```

### Try the SCD2 behaviour yourself
1. Run `dbt build --select +gold_items`.
2. In Databricks, update one row of `source.items` (for example change `category`) and set `updateDate` to a newer timestamp.
3. Run `dbt build --select +gold_items` again.
4. Query `gold.gold_items` for that `id`: you will see the old version closed with a `dbt_valid_to` date and a new current version with `dbt_valid_to = 9999-12-31`.

---

## 9. Data quality and testing

| Test | Type | Target | Severity |
|---|---|---|---|
| `unique`, `not_null` | Built-in generic | `bronze_sales.sales_id` | error |
| `generic_non_negative` | Custom generic | `bronze_sales.gross_amount` | error |
| `unique`, `not_null` | Built-in generic | `bronze_store.store_sk` | error |
| `accepted_values` (5 MegaMart store names) | Built-in generic | `bronze_store.store_name` | **warn** |
| `accepted_values` (`USA`, `Canada`) | Built-in generic | `bronze_store.country` | **warn** |
| `non_negative_test` | Singular | `bronze_sales` | error |

Warnings (rather than errors) on `accepted_values` mean a new store or country gets flagged without stopping the whole pipeline.

---

## 10. Gold layer output

> **Add your screenshot or sample rows here.**
> Suggested content: the `gold.gold_items` table (showing `dbt_valid_from`, `dbt_valid_to` and `9999-12-31` for current rows), and/or the `silver_salesinfo` result.

```
![Gold layer output](docs/gold_output.png)
```

---

## 11. Design decisions

- **Medallion architecture:** separates raw, cleaned and business-ready data so each layer has one job and can be tested independently.
- **`ref()` / `source()` everywhere:** no hard-coded table names, so dbt derives the DAG and run order automatically.
- **Config at the layer level, overrides at the model level:** `dbt_project.yml` sets the default (table, schema) for each layer, and `properties.yml` overrides only where needed (views for small dimensions).
- **Catalog from the target:** `database: '{{ target.catalog }}'` keeps the code environment-agnostic.
- **Custom schema macro:** clean, predictable schema names across environments.
- **SCD2 via dbt snapshots:** history is handled declaratively, with no hand-written merge logic.
- **Credentials outside the repo:** `profiles.yml` and `.env` are git-ignored.

---