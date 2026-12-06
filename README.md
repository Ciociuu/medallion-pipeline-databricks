# UK Used Cars: Medallion Pipeline on Databricks

An end-to-end data pipeline built with PySpark, SQL and Delta Lake on Databricks Free Edition. It ingests raw used-car listings, cleans and validates them, and produces analysis-ready tables, following the Bronze / Silver / Gold (Medallion) architecture. Orchestrated with a Databricks Job.

## Why this project?
Real data is messy. This project does not start from a clean tutorial dataset: the source file had rows broken by embedded quotes, model names silently converted into dates, and placeholder values. Finding, fixing and documenting those problems is the core of the work.

## Architecture

```mermaid
flowchart LR
    A[CSV from Kaggle] -->|manual upload| B[(Volume: landing.raw_files)]
    B --> C[Bronze<br/>raw_used_cars]
    C --> D[Silver<br/>clean_used_cars]
    C --> Q[Silver<br/>quarantine_used_cars]
    D --> E[Gold<br/>4 reporting tables]
```

## Dataset
UK used-car listings (`autotrader dataset.csv`) from Kaggle: **67,250 rows**, 11 columns (`make`, `model`, `name`, `price`, `year`, `miles`, `bhp`, `l` (engine litres), `trans`, `fuel`, plus a row index).

Source: [(https://www.kaggle.com/datasets/bhargavreddyvanga/100000ukusedcars?resource=download)]. The full dataset is not included in this repository; see the license on the Kaggle page.

## Pipeline steps

## 1. Bronze: ingestion
- Reads the CSV with *multiLine=true* and *escape='"'* (see data issue #1 below).
- Normalizes column names to snake_case, keeps evry value as a string (Bronze stays raw).
- Adds *_source_file* and *_ingested_at*.
- Writes a Delta table with *overwriteSchema*.

## 2. Profiling
A separate exploration notebook checks missing values, distinct categorical values, numeric ranges and duplicates. The Silver validation thresholds come from this profiling, not from guesses.

## 3. Silver: cleaning and validation
- Safe type conversion with *try_cast* (bad values become *NULL* instead of crashing the job).
- Standardizes *fuel* (typographic dashes normalized, 7 clean categories).
- Repairs model names corrupted into dates (see issue #2).
- Validation rules; a row failing any rule goes to the *quarantine* table with its reasons:

| Field | Rule |
|---|---|
| `price` | 100 to 5,000,000 |
| `year` | 1950 to 2026 |
| `miles` | 0 to 500,000 |
| `bhp` | 1 to 1,500 |
| `engine_litres` | 0.3 to 10 |
| `transmission` | `Manual` or `Automatic` |
| `fuel_type` | one of the 7 known categories |
| placeholder values | `price = 1234566` or `miles = 999999` |

- Exact-duplicate removal on the business columns (it found 0 duplicates; kept as a safeguard).

### 4. Gold: reporting tables (SQL)
| Table | Rows | What it answers | Techniques |
|---|---|---|---|
| `market_by_make` | 71 | Listings, average and median price, mileage per make | `GROUP BY`, `percentile_approx` |
| `price_by_age` | 54 | How price and mileage change with vehicle age | scalar subquery, aggregation |
| `fuel_share_by_year` | 123 | Share of each fuel type per year | window function (`SUM() OVER`) |
| `top_models_per_make` | 194 | Top 3 most listed models per make | CTE, `ROW_NUMBER()` |

### 5. Orchestration
A Databricks Job (`used_cars_medallion_pipeline`) runs three dependent serverless tasks: `bronze` → `silver` → `gold`.
![Databricks Job graph](docs/job_graph.png)

## Data quality findings

| # | Problem | Impact | Resolution |
|---|---|---|---|
| 1 | Quotes inside the `name` field (e.g. `19" Alloys`) broke CSV parsing | 8 rows had values shifted into the wrong columns (e.g. a price landing in `year`) | Fixed at ingestion with `multiLine` and `escape` options; verified at table level |
| 2 | Model names converted to dates in the source (`09-Mar`, `09-May`, `04-Apr`) | 241 rows (139 + 98 + 4) | Reconstructed in Silver as Saab `9-3`, Saab `9-5`, Morgan `4/4`; mapping confirmed against the `name` column |
| 3 | Impossible mileage (990,000; 902,000; 999,999; 1,900,000) | 4 rows | Quarantined (`miles_out_of_range`) |
| 4 | Placeholder values (price `1234566`, mileage `999999`) | 2 rows | Quarantined (`placeholder_value`) |
| 5 | Inconsistent fuel labels | Hybrid variants with typographic dashes | Standardized to 7 categories |
| 6 | Missing values / exact duplicates | None found | Checks kept in the pipeline |

**Result:** 67,250 rows in Bronze, **67,245 in Silver**, **5 in quarantine** (one row triggers two rules).

A note on a threshold: an early version rejected prices above 1,000,000, which wrongly quarantined real listings (Ferrari F40, McLaren P1). Profiling the rejected rows showed the rule was too strict, so the limit was raised to 5,000,000 and the obvious placeholder was handled by a separate rule.

## Sample results
Median asking price by vehicle age (age is measured against 2019, the latest year in the data):

| Age (years) | Listings | Median price (£) |
|---|---|---|
| 1 | 6,429 | 23,985 |
| 2 | 4,728 | 18,990 |
| 3 | 5,540 | 14,999 |
| 4 | 8,428 | 11,594 |
| 5 | 4,937 | 10,990 |
| 6 | 4,153 | 8,890 |
| 7 | 3,517 | 7,600 |

The median falls steadily with age. The *average* price shows a small bump at 5 years (£18,062 vs £17,801 at 4 years), which is why Gold reports the median alongside the mean.

## Repository structure

```
├── README.md
├── notebooks/
│   ├── 01_bronze_ingestion
│   ├── 02_profile_bronze
│   ├── 03_silver_cleaning
│   └── 04_gold_aggregations
├── data/sample/  
└── docs/       
```

## How to run
1. Create a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account.
2. Create the structure (replace `workspace` if your catalog has a different name):
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.landing;
   CREATE SCHEMA IF NOT EXISTS workspace.bronze;
   CREATE SCHEMA IF NOT EXISTS workspace.silver;
   CREATE SCHEMA IF NOT EXISTS workspace.gold;
   CREATE VOLUME IF NOT EXISTS workspace.landing.raw_files;
   ```
3. Download the dataset from Kaggle and upload the CSV to the `landing.raw_files` volume.
4. Clone this repo into a Databricks **Git folder**.
5. Run the notebooks in order (`01`, `03`, `04`; `02` is optional exploration), or create a Job with three dependent tasks (bronze → silver → gold).

## Limitations
- Single source file of 67K rows: modest for Spark, so the focus is on architecture and data quality rather than scale. The pipeline itself is not tied to this size.
- Validation thresholds were chosen by me from the profiled ranges; they are reasonable, not authoritative.
- The model-name repair covers only the three corrupted models found.
- Vehicle age is relative to the latest year in the dataset (2019), not the current year.
- Ingestion is a full overwrite; there is no incremental loading.

## Possible next steps
- Incremental ingestion (Auto Loader) instead of full overwrite.
- Automated tests for the validation rules.
- A dashboard on top of the Gold tables.
- A second source (e.g. registration data) joined in Gold.

## Tech
Databricks Free Edition (serverless) · PySpark · Spark SQL · Delta Lake · Unity Catalog · Databricks Jobs · Git/GitHub

## Author
Ciociu Ioan
**This file was made with Cluade AI**
