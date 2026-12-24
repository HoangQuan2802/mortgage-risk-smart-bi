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
