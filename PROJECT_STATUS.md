# MortgageRisk Smart BI — Project Status

Status version: 0.8 (2026-12-25)

**Current state: Phase 1 complete; Phase 2A IN_PROGRESS.** The data platform runs from raw files to a tested Gold star schema, with performance experiments and a README. No knowledge graph or agent code exists yet.

## 1. Budget and phase gates

| Phase | Planned active hours | Actual active hours | Gate |
|---|---:|---:|---|
| 1 — Big Data Processing and Governed Analytics | 22 | Not tracked | VERIFIED |
| 2 — Knowledge Graph and Agentic Text-to-SQL | 15–16 | Not tracked | IN_PROGRESS |
| Total | about 37–38 | Not tracked yet | |

The total was raised from 35 hours to cover the Neo4j knowledge graph.

## 2. Agreed scope and decisions

| Decision | Status | Rationale |
|---|---|---|
| Two independently deliverable phases | Agreed | Show data and analytics engineering before the AI milestone |
| No separate Phase 1 CV file (`docs/cv_phase_1.md`) | Agreed | Not needed now; verified figures are in the README and benchmark report |
| Keep the personal email in the commit history when the repository becomes public | Agreed | Owner's choice |
| Develop in WSL2 (Ubuntu), not native Windows | Agreed | Avoids the unofficial `winutils.exe` dependency and is closer to Linux production |
| PySpark owns Bronze/Silver processing | Agreed | Core Spark learning goal |
| dbt Core + dbt-duckdb owns Gold models and metrics | Agreed | SQL modeling, tests, metadata and lineage |
| Neo4j knowledge graph for schema linking and join paths | Agreed | Practice building a knowledge graph for Text-to-SQL |
| One LangGraph workflow (understand, query, verify) with bounded repair, not multiple agents | Agreed | Simpler to debug, lower latency and token cost |
| Offline, human-approved improvement loop based on traces and a fixed evaluation set | Agreed | The agent must not change itself at run time |
| Cloud tracing (for example LangSmith) only with synthetic data | Agreed | Query results from licensed data must not leave the machine |
| Streamlit chatbot as the demo interface (localhost) | Agreed | Easy to demonstrate |
| Public repository content uses no licensed data | Agreed | Freddie Mac data terms |
| Silver states what the source says; labels, thresholds (30+, 90+) and metrics belong to Gold | Agreed | Business definitions stay in tested, documented dbt models |
| Silver and Bronze folders are split by origination quarter, not reporting year | Agreed; kept after measurement at 1E | Safe vintage-level replay; queries by reporting month read all four folders |
| Use 2025 originations only, loaded in two batches (Q1–Q2, then Q3–Q4) | Agreed | Focus is data warehouse, BI and AI agent skills, not modeling |
| Rates exclude rows before the first payment month; payoff rate replaces "ever 90+ by vintage" | Agreed | Short histories make the vintage measure almost all zeros |
| One mart with additive components instead of three marts | Implemented | It serves all eight metrics and six dimensions; the agent chooses only between mart and fact |

The experiments used the 2025 data only; more years remain optional. Results are in `docs/benchmark_report.md`.

## 3. Environment, data and contracts

| Item | Current value |
|---|---|
| Host | Windows 11; Intel Core Ultra 7 255HX (20 cores); 31.4 GB RAM; 370 GB free on the system drive |
| Development OS | Ubuntu 26.04.1 LTS on WSL2; 20 cores; 15 GiB RAM available to WSL |
| Java | OpenJDK 17.0.21.1 |
| Python | 3.11.18 (virtual environment managed by uv) |
| Spark | PySpark 4.1.4, local mode; py4j 0.10.9.9 |
| Docker | 29.10.1 (host), intended for Neo4j |
| DuckDB, dbt | DuckDB 1.5.6, dbt-core 1.12.8, dbt-duckdb 1.12.0 |
| Neo4j, LangGraph | Not installed for this project |
| Official dataset | Freddie Mac Single-Family Loan-Level Dataset |
| Terms of use | Version effective November 2025 reviewed; local use only, no redistribution of data |
| Files received | `historical_data_2025.zip`, downloaded 2026-12-23; checksum in the data card |
| Rows | 1,089,512 loans; 11,335,540 loan-months; about 1.46 GB raw text |
| Field counts | 31 (origination) and 35 (performance), matching the July 2026 file layout |
| Bronze layer | `data/bronze/<orig or perf>/origination_vintage=<quarter>/`, Snappy Parquet, all source columns as strings plus lineage columns; 150 MB on disk |
| Load manifest | `artifacts/manifests/bronze.json` (local, ignored by Git): status, SHA-256, row counts, timestamps per file type and quarter |
| Coverage and codes | Reporting months 2025-01 to 2026-06; codes profiled (see data card) |
| Grain | Verified unique: one row per loan; one row per loan and month |
| Silver layer | `data/silver/loans` (16 MB) and `data/silver/monthly` (62 MB), by origination quarter |
| Gold layer | `data/warehouse.duckdb` (42 MB): tables `dim_date`, `dim_geography`, `dim_loan`, `state_names` (seed), `mart_monthly_credit_risk` (125,975 rows); views `stg_loans`, `stg_monthly`, `fact_monthly_performance` (read Silver Parquet) |
| Metric contract | `docs/metric_contract.md` version 1.0, eight metrics |
| LLM provider and data permissions | Pending Phase 2 |

## 4. Task tracker

| ID | Task | Hours planned | State | Evidence / expected output |
|---|---|---:|---|---|
| 1A | Setup, data feasibility, small RDD exercise | 3 | VERIFIED | `requirements.txt`, `exercises/01_rdd_basics.py`, `docs/data_card.md` |
| 1B | Bronze ingestion, manifest, replay-safe intake | 3.5 | VERIFIED | `src/mortgage_risk/pipeline/` (`schemas.py`, `ingestion.py`, `bronze.py`, `manifest.py`) |
| 1C | Silver cleaning, joins, windows, temporal features | 4 | VERIFIED | `data_profile.py`, `silver_loans.py`, `silver_monthly.py`, `tests/test_silver_monthly.py` |
| 1D | dbt-duckdb Gold, marts, tests and docs | 4 | VERIFIED | `dbt_project/`, `docs/metric_contract.md` |
| 1E | Three controlled performance experiments | 4 | VERIFIED | `src/mortgage_risk/benchmark/`, `docs/benchmark_report.md` |
| 1F | Phase 1 release review and README | 1.5 | VERIFIED | `README.md`, `docs/images/lineage.png`; scan of tracked files and history found no data, secrets or personal paths |
| 2A | Neo4j knowledge graph and metric catalog | 4 | IN_PROGRESS | Graph built from dbt metadata and approved metrics |
| 2B | LangGraph workflow and SQL guardrails | 5 | NOT_STARTED | Agent and safety checks |
| 2C | Evaluation (about 20 questions) and improvement loop | 3 | NOT_STARTED | Evaluation report |
| 2D | Streamlit chatbot, documentation, final CV | 3 | NOT_STARTED | Demo, `docs/cv_final.md` |

States: NOT_STARTED, IN_PROGRESS, BLOCKED, VERIFIED, DEFERRED. Nothing is marked VERIFIED without evidence.

## 5. Benchmark and test evidence

| ID | Check | Measured result | State |
|---|---|---|---|
| Exercise 01 | Delinquent loan-months per state on 6 synthetic loans, RDD and DataFrame API | CA 2, NY 1, TX 5 from both; matches a hand count | Run successfully |
| EXP-A | Text versus Parquet | Full aggregation 1.09 s to 0.58 s; read 1,264.85 to 52.89 MiB; size 1,257.2 to 128.9 MiB | VERIFIED |
| EXP-B | Folders by origination quarter versus reporting month | One month: read 52.58 to 5.33 MiB; size 63.3 to 126.9 MiB; time differences negligible | VERIFIED |
| EXP-C | Join and shuffle strategy | Sort-merge 0.86 s, broadcast 1.17 s; 8 partitions 0.20 s, 2,000 partitions 1.61 s | VERIFIED |
| Bronze reconciliation | Source line count versus Parquet rows, 8 files | All match: 1,089,512 origination and 11,335,540 performance rows; 0 malformed rows | VERIFIED |
| Bronze replay | Reload of 2025 Q3, then batch 2 rerun with an unchanged source | No duplicate rows, other quarters untouched; rerun skipped | VERIFIED |
| Manifest behaviour (synthetic files) | Rerun, forced reload, changed source, missing completion marker, row count mismatch, retry | Behaved as designed; run manually, no automated test in the repository | Checked manually |
| Raw text versus Bronze size | All four quarters | About 1.46 GB text to 150 MB Parquet (includes added lineage columns); speed not measured | Measured |
| Bronze profile | Key uniqueness, relationships, codes, ranges | Keys unique; 0 orphan rows; 125 loans without monthly rows | VERIFIED |
| Silver reconciliation | Silver rows versus Bronze manifest, 8 loads | All match | VERIFIED |
| Silver window logic | `python -m pytest`, synthetic history | 6 passed | VERIFIED |
| dbt build on real data | Models, seed and tests | Last reported build: 28 of 28 passed, before dbt registered the two mart `not_null` tests (stale partial parse). `dbt docs generate` then compiled all 30 nodes; both conditions checked by query: 0 nulls | VERIFIED |
| Mart versus fact | `assert_mart_matches_fact` and eight metrics for 2026-06 | All match | VERIFIED |
| End-to-end loan count | Active loans in 2026-06 = loans − loans without history − closed loans | 988,682 on both sides | VERIFIED |
| Lineage | `dbt docs serve` | Graph reviewed: Silver sources to staging, dimension, fact and mart | Reviewed |
| Agent checks | | Not executed | NOT_STARTED |

Open evidence gaps: no Spark UI screenshot is stored in the repository, and the execution plan of the Silver jobs has not been captured.

Observation from Exercise 01 (Spark UI): four jobs; the RDD `reduceByKey` job has two stages separated by a shuffle. The DataFrame plan shown by `explain()` is the initial AQE plan; the final executed plan has not been inspected yet.

## 6. dbt and agent artifacts

dbt artifacts (`manifest.json`, `catalog.json`) are generated locally in `dbt_project/target/` (ignored by Git). No agent artifacts. Mock-only outcomes will never be reported as live LLM accuracy.

## 7. Repository files and publication status

- Files: `.gitignore`, `requirements.txt`, `pytest.ini`, `exercises/01_rdd_basics.py`, `docs/data_card.md`, `docs/metric_contract.md`, `docs/benchmark_report.md`, `src/mortgage_risk/` (package, pipeline and benchmark modules), `tests/test_silver_monthly.py`, `dbt_project/`, `PROJECT_STATUS.md`.
- Excluded on purpose: the private project instructions file, the virtual environment, data and secrets.
- Remote: pushed to GitHub (`HoangQuan2802/mortgage-risk-smart-bi`), intended to stay private until a Phase 1 review.

## 8. Open risks

1. Freddie Mac terms forbid giving the data or derived products to third parties; public research results must be non-commercial and must not allow the data to be recreated. Review before making the repository public.
2. Metric definitions must handle unknown (`XX`), REO, terminated and before-first-payment rows explicitly. Balances of loans aged six months or less are rounded to USD 1,000 by the provider.
3. WSL currently receives about half of the host RAM; raise the limit only if a workload needs it.
4. A load that fails halfway can leave that quarter's Bronze folder incomplete (no staging folder); the manifest marks it failed and it must be rerun before downstream use. The manifest supports one pipeline run at a time.
5. The data is small enough for single-machine tools; Spark usage is a learning goal and must be described as local mode, not a cluster.
6. 2025 loans have short histories, so delinquency cases are rare (about 0.54% of loan-months at 30+ days); synthetic fixtures must cover them.

## 9. CV checkpoints

| Milestone | Expected file | Verified claims | State |
|---|---|---|---|
| Phase 1 | `docs/cv_phase_1.md` | None | DEFERRED |
| Phase 2 | `docs/cv_final.md` | None yet | NOT_STARTED |

## 10. Exact next step

Phase 2A: run Neo4j locally with Docker, then load tables, columns, join paths and the eight metrics from the dbt artifacts and the metric contract.
