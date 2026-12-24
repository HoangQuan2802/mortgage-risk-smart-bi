# MortgageRisk Smart BI

A small lakehouse for mortgage credit risk analytics, built with PySpark, dbt and DuckDB on the Freddie Mac Single-Family Loan-Level Dataset. The next phase adds a Neo4j knowledge graph and a LangGraph agent that answers questions in natural language.

| Phase | Scope | Status |
|---|---|---|
| 1 | Data platform: ingestion, cleaning, warehouse, metrics, benchmarks | Complete |
| 2 | Knowledge graph, Text-to-SQL agent, evaluation, Streamlit chatbot | Not started |

## Architecture

```mermaid
flowchart LR
    A[Pipe-delimited files] -->|PySpark| B[Bronze Parquet]
    B -->|PySpark| C[Silver Parquet]
    C -->|dbt + DuckDB| D[Gold: star schema and mart]
    D -.->|Phase 2| E[Knowledge graph + agent]
```

| Layer | What happens |
|---|---|
| Bronze | Explicit schemas, all columns kept as text, lineage columns, load manifest with SHA-256 so unchanged quarters are skipped |
| Silver | Data contract checks, typed columns, explicit handling of "not available" codes, window functions for each loan's delinquency history |
| Gold | Star schema (`dim_loan`, `dim_date`, `dim_geography`, `fact_monthly_performance`) and one mart with additive metric components |

## Data scale

2025 originations, reporting months 2025-01 to 2026-06.

| Item | Value |
|---|---:|
| Loans | 1,089,512 |
| Loan-month rows | 11,335,540 |
| Performance data as text / as Bronze Parquet | 1,257 MiB / 129 MiB |

Spark runs in local mode on one laptop, not on a cluster.

## How the data is processed

The work is split by the kind of job. **PySpark** does the heavy, row-level work over every file. **DuckDB** answers analytical SQL over the result.

| | PySpark (Bronze, Silver) | DuckDB (Gold) |
|---|---|---|
| Job | Parse, check, type, build each loan's history | Join, aggregate, serve metrics |
| Input | Pipe-delimited text, then Parquet | Silver Parquet |
| Unit of parallel work | Partitions, one task per core slot | Threads working through chunks of each file |
| Code | `src/mortgage_risk/pipeline/` | `dbt_project/` |

### PySpark: from text files to clean history

**1. A file is split and read in parallel.** Spark cuts each text file into partitions by size and reads them at the same time on 20 cores. The 2025 Q1 performance file (about 3.1 million rows) becomes 20 partitions.

**2. The schema is declared, not guessed.** The files have no header. Declaring every column avoids an extra pass to infer types and keeps codes such as `XX` or `999` as text until Silver gives them a meaning. `PERMISSIVE` mode keeps malformed lines in a separate column so they can be counted.

**3. Nothing runs until a result is needed.** Reading, adding columns and joining only build a plan. A write or a count executes it, so Spark can optimize the whole plan and read only what is used.

**4. Output is Parquet, one folder per origination quarter.** Parquet stores columns separately and compresses them: the performance data shrinks from 1,257 MiB to 129 MiB. A reload overwrites one quarter's folder only, so it cannot duplicate rows.

**5. Loan history uses window functions.** Rows are redistributed by `loan_id` (a shuffle) and sorted by month, so that each loan's months sit together:

```python
by_loan = Window.partitionBy("loan_id").orderBy("month_index")
# From the loan's first month up to the current one: never looks ahead.
to_date = by_loan.rowsBetween(Window.unboundedPreceding, Window.currentRow)
# A calendar range: still correct when a month is missing.
last_3_months = by_loan.rangeBetween(-2, Window.currentRow)
```

**6. Work is bounded.** Silver is built one quarter at a time. This is safe because a loan belongs to exactly one quarter, so its whole history is processed together.

**7. Every step is checked.** Before writing, one aggregation verifies the data contract (row count, keys, status codes, type conversion). After writing, the row count is compared again.

### DuckDB: analytical SQL on the Parquet files

**1. No load step.** dbt models read the Silver Parquet files directly with `read_parquet`, including the folder name as a column.

**2. Only the needed data is read.** DuckDB pushes column selection and filters down into the file scan. The plan of a one-month balance query shows both:

```text
READ_PARQUET
  Projections: current_actual_upb
  Filters:     reporting_month = '2026-06-01'::DATE
```

**3. Columnar, multi-threaded execution.** Values are processed in batches, on 20 threads in one process.

**4. Store small tables, compute the large one.**

| Object | Stored as | Reason |
|---|---|---|
| Dimensions | Table | Small and reused |
| `fact_monthly_performance` | View over Parquet | Avoids a second copy of 11.3 million rows |
| `mart_monthly_credit_risk` | Table, 125,975 rows | Questions do not scan the fact again |

The mart keeps numerators and denominators, not rates, so any grouping is still computed correctly.

In a one-off check (warm cache, median of five runs), the monthly 30+ delinquency rate for all 18 months took 47 ms on the fact view and 1.3 ms on the mart, with the same result.

### What this does and does not show

The data set (about 1.46 GB of text) fits comfortably on one machine, so a cluster is not needed. The techniques used here (partitioning, shuffles, columnar storage, pushdown, pre-aggregation) are the ones that matter at larger scale, but this project has not been run on a cluster or on a much larger data set.

## Data lineage

![dbt lineage graph](docs/images/lineage.png)

## Data quality

- Row counts reconciled from the source files to Bronze and Silver for every quarter.
- 6 `pytest` tests for the window logic, on synthetic loan histories.
- dbt tests for keys, relationships and grain, and checks that the mart matches the fact table.
- Eight metrics for June 2026 computed on the mart match independent queries on the fact table.

## Performance experiments

| Experiment | Finding |
|---|---|
| Text versus Parquet | Parquet read 24 times less data and was 1.8 times faster on a full aggregation |
| Folders by reporting month versus origination quarter | By month read 10 times less for one month, but doubled the size; kept folders by quarter |
| Join strategy | A forced broadcast join (1.17 s) was slower than sort-merge (0.86 s) on this machine |
| Shuffle partitions | 8 partitions took 0.20 s, 2,000 took 1.61 s |

Method and limitations: [benchmark report](docs/benchmark_report.md).

## Run it yourself

The data is not included. Register with Freddie Mac, accept their terms and download the 2025 file.

Requirements: Linux or WSL2, Java 17, [uv](https://docs.astral.sh/uv/).

```bash
uv venv --python 3.11
source .venv/bin/activate
uv pip install -r requirements.txt

# Unpack the yearly file, then each quarterly file inside it.
mkdir -p data/raw
cp /path/to/historical_data_2025.zip data/raw/
python -m zipfile -e data/raw/historical_data_2025.zip data/raw/2025
for f in data/raw/2025/*.zip; do python -m zipfile -e "$f" data/raw/2025/txt; done

export PYTHONPATH=src
python -m mortgage_risk.pipeline.bronze --batch-id batch1 --quarters 2025Q1 2025Q2
python -m mortgage_risk.pipeline.bronze --batch-id batch2 --quarters 2025Q3 2025Q4
python -m mortgage_risk.pipeline.silver_loans --quarters 2025Q1 2025Q2 2025Q3 2025Q4
python -m mortgage_risk.pipeline.silver_monthly --quarters 2025Q1 2025Q2 2025Q3 2025Q4

dbt build --project-dir dbt_project --profiles-dir dbt_project
python -m pytest
```

## Documentation

- [Data card](docs/data_card.md): source, terms, fields and known quirks
- [Metric contract](docs/metric_contract.md): definition of every metric
- [Benchmark report](docs/benchmark_report.md)
- [Project status](PROJECT_STATUS.md): decisions, evidence and open risks

## Limitations

- One vintage year with short histories, so serious delinquency is rare. This is descriptive analytics, not a risk model.
- The load manifest supports one pipeline run at a time, and a failed load must be rerun.
- No scheduler, CI or cloud deployment.

## Data terms

The Freddie Mac dataset is used under its own terms. This repository contains code and aggregate results only, no loan-level data. This project is not affiliated with or endorsed by Freddie Mac.
