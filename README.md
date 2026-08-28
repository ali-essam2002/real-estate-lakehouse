<div align="center">

# Real Estate Lakehouse

**An end-to-end data engineering platform for the Egyptian real estate market.**
Raw listings are ingested, cleaned, and modeled into a star-schema Data Warehouse on Databricks, then served through Power BI dashboards and a natural-language SQL assistant.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=flat-square&logo=apache-spark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00AAD2?style=flat-square&logo=delta-lake&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=flat-square&logo=powerbi&logoColor=black)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=flat-square&logo=streamlit&logoColor=white)
![LangChain](https://img.shields.io/badge/LangChain-1C3C3C?style=flat-square&logo=langchain&logoColor=white)
![License](https://img.shields.io/badge/License-See_LICENSE-lightgrey?style=flat-square)

</div>

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Data Model](#data-model)
- [Pipeline Details](#pipeline-details)
  - [Bronze Layer — Ingestion](#-bronze-layer--ingestion)
  - [Silver Layer — Cleansing & Transformation](#-silver-layer--cleansing--transformation)
  - [Gold Layer — Star Schema Data Warehouse](#-gold-layer--star-schema-data-warehouse)
- [AI Assistant — Natural Language to SQL](#ai-assistant--natural-language-to-sql)
- [Dashboards](#dashboards)
- [Repository Structure](#repository-structure)
- [Getting Started](#getting-started)
- [Data Quality & Engineering Practices](#data-quality--engineering-practices)
- [Roadmap](#roadmap)
- [License](#license)

---

## Overview

This project demonstrates a production-style, end-to-end data engineering pipeline for real estate listings collected across Egypt. It takes raw, inconsistent, multi-format source data and turns it into a governed, analysis-ready Data Warehouse — following the **Medallion Architecture** pattern (Bronze → Silver → Gold) on top of **Databricks** and **Delta Lake**.

The finished warehouse serves two consumers:

1. **Power BI dashboards** for business users who want to explore developer performance and geographic pricing trends visually.
2. **A conversational AI assistant** for users who prefer to ask questions in plain English or Arabic and get an answer without writing SQL themselves.

The goal of the project is to show that a single, well-modeled warehouse can support both traditional BI and modern LLM-powered analytics without duplicating logic — both consumers read from the same Gold-layer star schema.

---

## Architecture

Data flows through three progressively refined layers, each stored as a Delta table in Unity Catalog. Every layer is idempotent and can be re-run safely; the Gold layer is rebuilt from Silver on each run rather than incrementally patched, which keeps the model simple and auditable.

```mermaid
flowchart LR
    A[(Raw Parquet Files<br/>Databricks Volume)] -->|Ingest| B[(Bronze<br/>Raw Table)]
    B -->|Clean, Standardize,<br/>Impute Nulls| C[(Silver<br/>Cleansed Table)]
    C -->|Model into<br/>Star Schema| D[(Gold<br/>Data Warehouse)]

    subgraph "Gold Layer — Star Schema"
      direction TB
      D1[Fact_Sales]
      D2[Dim_Location]
      D3[Dim_Property]
      D4[Dim_Developer]
      D5[Dim_Date]

      D1 --> D2
      D1 --> D3
      D1 --> D4
      D1 --> D5
    end

    D --> E([Power BI<br/>Dashboards])
    D --> F([AI Assistant<br/>Text-to-SQL])

    classDef bronze fill:#cd7f32,stroke:#333,stroke-width:2px,color:#fff;
    classDef silver fill:#c0c0c0,stroke:#333,stroke-width:2px,color:#000;
    classDef gold fill:#ffd700,stroke:#333,stroke-width:2px,color:#000;
    classDef consumer fill:#2e8b57,stroke:#333,stroke-width:2px,color:#fff;

    class B bronze;
    class C silver;
    class D,D1,D2,D3,D4,D5 gold;
    class E,F consumer;
```

**Why Medallion Architecture?** Separating raw, cleansed, and modeled data into distinct layers means each stage has a single responsibility. If a downstream metric looks wrong, you can trace it back layer by layer instead of untangling one monolithic transformation script. It also means the Bronze layer can be replayed at any time to rebuild everything downstream, since raw data is never mutated in place.

---

## Data Model

The Gold layer is a conventional **star schema**: a central fact table holding transactional measures, surrounded by descriptive dimension tables. This shape is deliberately chosen over a normalized OLTP-style schema because it is optimized for the kind of aggregate, filter, and group-by queries that both Power BI and the SQL assistant generate.

```mermaid
erDiagram
    FACT_SALES {
        string Sale_Key PK
        int Sale_Date_Key FK
        int Delivery_Date_Key FK
        string Location_Key FK
        string Property_Key FK
        string Developer_Key FK
        int Total_Price
        double Down_Payment_Pct
        int Installment_Years
        double Price_Per_SqM
        double Payment_Flexibility_Score
        double Demand_Score
        double Developer_Strength_Score
    }

    DIM_DATE {
        int Date_Key PK
        date Full_Date
        int Day
        int Month
        string Month_Name
        int Quarter
        int Year
        int Week_Number
        string Day_Name
    }

    DIM_LOCATION {
        string Location_Key PK
        string City
        string District
        string Compound_Name
    }

    DIM_DEVELOPER {
        string Developer_Key PK
        string Developer_Name
        string Market_Reputation
        string Delivery_Punctuality
        string Previous_Projects
    }

    DIM_PROPERTY {
        string Property_Key PK
        string Unit_Type
        double Size_SqM
        int Rooms_Count
        int Bathrooms_Count
        string Floor_Level
        string View_Type
        boolean Smart_Home_Ready
        boolean Has_Pool
        boolean Gym
        string Security
        int Parking_Spots
        double Latitude
        double Longitude
    }

    FACT_SALES }o--|| DIM_DATE : "Sale_Date_Key / Delivery_Date_Key"
    FACT_SALES }o--|| DIM_LOCATION : "Location_Key"
    FACT_SALES }o--|| DIM_DEVELOPER : "Developer_Key"
    FACT_SALES }o--|| DIM_PROPERTY : "Property_Key"
```

A few modeling notes:

- **Role-playing dimension.** `Dim_Date` is joined twice — once for `Sale_Date_Key` and once for `Delivery_Date_Key` — a standard star-schema technique that avoids duplicating the date dimension.
- **Surrogate keys.** Every dimension uses a hashed surrogate key (`xxhash64` over the natural key columns) rather than the natural key itself, which keeps joins fast and insulates the fact table from upstream key changes.
- **Enforced integrity.** Primary and foreign key constraints are explicitly registered in Unity Catalog (`04_Gold_Constraints.py`), so the relationships shown above are not just documentation — they are enforced by the catalog and visible in Databricks' native ER diagram viewer.
- **Pre-computed KPIs live in the fact table.** Metrics like `Demand_Score` and `Developer_Strength_Score` are calculated once during the Gold build rather than recomputed in every downstream report, keeping Power BI and the SQL assistant consistent with each other by construction.

---

## Pipeline Details

### 🟫 Bronze Layer — Ingestion

**Notebook:** `01_Bronze_Ingestion.py`

The Bronze layer is the raw, untouched landing zone. Parquet files are read directly from a Databricks Volume (`raw_real_estate`) and loaded as-is into a Delta table (`real_estate_bronze`). No transformations, filtering, or type casting happen at this stage — the intent is to preserve an exact, replayable copy of the source data so that any downstream cleaning logic can be revised later without needing to re-extract from the original source.

### ⬜ Silver Layer — Cleansing & Transformation

**Notebook:** `02_Silver_Cleansing.py`

This is the most involved layer in the pipeline, and where the bulk of the data quality work happens. It takes the raw Bronze data — which includes messy Arabic and English text, inconsistent date formats, corrupted developer names, and JSON-encoded amenity fields — and produces a single, analysis-ready Silver table.

Key transformations include:

- **Text standardization.** City, District, Compound Name, Unit Type, and View Type fields are trimmed, whitespace-collapsed, and title-cased, with nulls defaulted to `"Unknown"` rather than dropped.
- **Multi-format date parsing.** Both the transaction `Date` and `Delivery_Date` columns arrive in a mix of formats (`yyyy-MM-dd`, `MM/dd/yyyy`, `dd-MMM-yyyy`, `MMM dd, yyyy`, and more). A `coalesce` chain of `try_to_date` attempts tries each format in sequence, and a sanity check discards any date that falls outside a realistic year range for the dataset.
- **Numeric cleaning.** `Total_Price` is stripped of non-numeric characters and cast to a positive integer; `Size_SqM` is validated as strictly positive; `Down_Payment_Pct` is bounded to `[0, 100]` and `Installment_Years` to `[0, 30]`.
- **Rule-based district enrichment.** Where a listing only has a broad governorate name (e.g. "Cairo") instead of a specific district, a price-tier-aware routing function assigns a plausible district from a curated list of luxury, medium, and economic neighborhoods based on the listing's price per square meter.
- **Developer name normalization.** A hand-curated mapping dictionary corrects known corruptions in Arabic developer names (spacing errors, OCR-style splits) so the same developer isn't fragmented into multiple entities downstream.
- **JSON amenity extraction.** The `Amenities_JSON` column is parsed with an explicit schema to extract `has_pool`, `gym`, `security`, and `parking_spots` as first-class columns.
- **Hierarchical window imputation.** Missing values for fields like `Previous_Projects`, `Transport_Index`, and `Nearby_Schools_Score` are filled using a fallback hierarchy — first by Developer, then by District, then by City — using `percentile_approx` over partitioned windows, so imputed values stay locally representative rather than defaulting to a single global average.
- **Derived KPIs.** `Price_Per_SqM`, `Payment_Flexibility_Score` (installment years relative to down payment), `Payment_Type` (cash vs. installment, inferred from down payment and installment terms), and `Is_Ready_To_Move` (delivery date vs. today) are all computed here so they're available consistently to every downstream consumer.

### 🟨 Gold Layer — Star Schema Data Warehouse

**Notebooks:** `03_Gold_DWH.py`, `04_Gold_Constraints.py`

The Gold layer reshapes the flat Silver table into the star schema described above.

`03_Gold_DWH.py`:
- Builds `Dim_Date` as a gapless calendar spanning 2018–2030, so every possible sale or delivery date has a matching row regardless of whether it appears in the source data.
- Builds `Dim_Location`, `Dim_Developer`, and `Dim_Property` as distinct sets of descriptive attributes, each assigned a hashed surrogate key.
- For `Dim_Developer`, resolves each developer's most frequent `Market_Reputation` and `Delivery_Punctuality` value using a windowed mode calculation, so a developer with a handful of inconsistent historical ratings still gets one clean, representative value.
- Computes fact-level KPIs — `Demand_Score` (relative listing volume by district) and `Developer_Strength_Score` (a weighted blend of reputation, project count, and punctuality) — before assembling the final fact table.
- Joins the enriched Silver data against all four dimensions using broadcast joins (since the dimensions are small relative to the fact table) to resolve surrogate keys, then writes the final `fact_sales` table with only keys and measures — no descriptive attributes, which keeps the fact table narrow and fast to scan.

`04_Gold_Constraints.py`:
- Registers `NOT NULL` and `PRIMARY KEY` constraints on every dimension's surrogate key and on the fact table's `Sale_Key`.
- Registers `FOREIGN KEY` constraints linking the fact table to all four dimensions, including the two role-playing links to `Dim_Date`.
- These constraints are applied with `RELY`, which tells Databricks' query optimizer it can trust the relationships for join elimination and other optimizations, and also makes the model render correctly as a connected ER diagram inside Unity Catalog.

---

## AI Assistant — Natural Language to SQL

**File:** `app.py`

Alongside the BI layer, this project includes a working conversational assistant that lets users query the Gold warehouse in plain English or Arabic instead of writing SQL. It's built with **Streamlit** for the interface, **LangChain** to orchestrate the query pipeline, and **Google Gemini** (`gemini-2.5-flash`) as the underlying language model, connecting to the warehouse through a Databricks SQL Warehouse via SQLAlchemy.

The assistant works in four stages:

1. **Scope classification.** Before generating any SQL, the user's question is passed through a lightweight classifier prompt that returns a structured JSON verdict: is this question actually about the real estate data in scope (`IN_SCOPE`), completely unrelated (`OOS_GENERAL`), about a geography not covered by the dataset (`OOS_GEO`), about unsupported details like interior finishes (`OOS_UNSUPPORTED`), or too ambiguous to answer (`OOS_AMBIGUOUS`)? Out-of-scope questions are politely declined in Arabic without ever reaching the SQL generation step.
2. **Text-to-SQL generation.** In-scope questions are passed to a `create_sql_query_chain` prompted with explicit schema context — the fact table's foreign keys, its core measures, and the descriptive columns available on each dimension — so the model has enough structure to write a correct, joined query without hallucinating column names.
3. **Safety guardrails.** Before execution, the generated SQL is scanned for destructive keywords (`DROP`, `DELETE`, `UPDATE`, `INSERT`, `ALTER`, `TRUNCATE`, `GRANT`, `REVOKE`) and rejected if any are present. Queries without an explicit `LIMIT` or aggregate function are automatically capped at 20 rows to prevent accidental full-table scans from the UI.
4. **Natural language answer generation.** The original question, the generated SQL, and the query result are all passed back to Gemini in a final prompt that instructs it to answer strictly in the same language the user asked in — so an English question gets an English answer, and an Arabic question gets an Arabic answer.

The app also maintains short conversational context (the last few exchanges) so follow-up questions like "and what about Sheikh Zayed?" can be resolved without the user having to restate the full question, and it exposes the generated SQL in a collapsible panel so technically curious users can verify exactly what query answered their question.

---

## Dashboards

Two Power BI dashboards sit on top of the Gold warehouse, built directly against `project.pbix`.

### Developer Analysis
Lets a user select a single developer and immediately see their average demand score, total previous projects, payment flexibility score, market reputation, and delivery punctuality — a quick health check on any developer in the dataset.

<img src="Power BI Analysis\DeveloperAnalysis.png" alt="Developer Analysis dashboard" width="850">

### Geographic ROI
A city-level map of average price per square meter, paired with a curve showing how price per square meter falls off with distance from the city center, a listings-count breakdown by city, and a ranked table of "cities in demand" scored by demand and installment flexibility, with a star rating for quick comparison.

<img src="Power BI Analysis\Geographic Analysis .png" alt="Geographic ROI dashboard" width="850">

*(Full interactive report file: `project2.pbix`)*

---

## Repository Structure

```text
├── bronze/
│   └── 01_Bronze_Ingestion.py       # Layer 1: Load raw parquet into a Delta table
├── silver/
│   └── 02_Silver_Cleansing.py       # Layer 2: Standardize, clean, and impute
├── gold/
│   ├── 03_Gold_DWH.py               # Layer 3: Build dimensions and fact table
│   └── 04_Gold_Constraints.py       # Layer 3: Apply PK/FK constraints in Unity Catalog
├── assistant/
│   ├── app.py                       # Streamlit + Gemini natural-language SQL assistant
│   └── run.bat                      # Windows launcher for the assistant
├── assets/
│   ├── developer_analysis.png       # Dashboard screenshot
│   └── geographic_roi.png           # Dashboard screenshot
├── project2.pbix                    # Power BI report
├── LICENSE
└── README.md
```

---

## Getting Started

### Prerequisites

1. **Databricks Workspace** with Unity Catalog enabled, so table constraints and the ER diagram viewer are available.
2. **Compute Cluster** running Databricks Runtime (DBR) 13.0 or later for PySpark compatibility.
3. **Raw Data** — real estate parquet files loaded into a designated Databricks Volume (e.g. `raw_real_estate`).
4. **For the AI assistant specifically:**
   - A running Databricks SQL Warehouse (for the JDBC/ODBC connection string used by SQLAlchemy).
   - A Google Gemini API key.
   - Python 3.10+ locally, with `streamlit`, `langchain`, `langchain-community`, `langchain-google-genai`, `langchain-classic`, `sqlalchemy`, `databricks-sql-connector`, and `python-dotenv` installed.

### Running the Data Pipeline

Run the notebooks in Databricks in the following order:

1. `bronze/01_Bronze_Ingestion.py`
2. `silver/02_Silver_Cleansing.py`
3. `gold/03_Gold_DWH.py`
4. `gold/04_Gold_Constraints.py`

Alternatively, chain all four notebooks into a single Databricks Workflow with sequential task dependencies for scheduled, automated runs.

### Running the AI Assistant Locally

Install dependencies:

```bash
pip install -r requirements.txt
```

Create a `.env` file in the project root with your credentials:

```
DATABRICKS_HOST=your-workspace-hostname
DATABRICKS_TOKEN=your-personal-access-token
DATABRICKS_HTTP_PATH=your-sql-warehouse-http-path
GEMINI_API_KEY=your-gemini-api-key
```

Then launch the app:

```bash
streamlit run app.py
```

On Windows, `run.bat` provides a one-click launcher that activates the local virtual environment and starts Streamlit.

---

## Data Quality & Engineering Practices

A few practices worth calling out explicitly, since they're easy to miss when just skimming the notebooks:

- **No silent row drops.** Throughout the Silver layer, invalid values are converted to `null` or a labeled `"Unknown"` rather than filtering rows out entirely — preserving the true row count from source to warehouse and making data completeness auditable.
- **Locally representative imputation.** Rather than filling every missing numeric value with a single global mean, imputation follows a Developer → District → City fallback hierarchy, so a missing value for a listing in an expensive neighborhood isn't quietly replaced with a citywide average that doesn't reflect its context.
- **Idempotent writes.** Every table write across all three layers uses `overwrite` mode with `overwriteSchema` enabled, so notebooks can be safely re-run from scratch at any point without needing manual cleanup or `MERGE` logic.
- **Constraints as documentation.** Rather than relying on a README diagram to describe how tables relate, the actual PK/FK constraints are registered in Unity Catalog — so the relationships are enforced by the platform and automatically visible in Databricks' catalog explorer, not just described in prose.
- **Consistent KPIs by construction.** Because metrics like `Demand_Score` and `Payment_Flexibility_Score` are computed once in the Gold layer rather than recalculated independently in Power BI and in the SQL assistant's prompts, both consumers are guaranteed to report the same numbers for the same question.

---

## Roadmap

- [ ] Package the AI assistant's dependencies into a `requirements.txt` / `pyproject.toml` for reproducible installs.
- [ ] Move hardcoded catalog/schema/table names into a shared configuration module used by all four notebooks.
- [ ] Add automated data quality checks (e.g. row count and null-rate assertions) between layers.
- [ ] Orchestrate the four notebooks as a scheduled Databricks Workflow with alerting on failure.
- [ ] Extend the AI assistant with conversational memory beyond the last few turns, and add response caching for repeated questions.

---

## License

See [`LICENSE`](./LICENSE).
