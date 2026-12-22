# MortgageRisk Smart BI — Project Status

Status version: 0.3 (2026-12-23)

**Current state: Phase 1A VERIFIED; Phase 1B NOT_STARTED.** The environment is set up, a first Spark exercise runs, and the 2025 origination data has been downloaded and inspected (see `docs/data_card.md`). No pipeline code exists yet.

## 1. Budget and phase gates

| Phase | Planned active hours | Actual active hours | Gate |
|---|---:|---:|---|
| 1 — Big Data Processing and Governed Analytics | 22 | Not tracked yet | IN_PROGRESS |
| 2 — Knowledge Graph and Agentic Text-to-SQL | 15–16 | 0 | NOT_STARTED |
| Total | about 37–38 | Not tracked yet | |

The total was raised from 35 hours to cover the Neo4j knowledge graph.

## 2. Agreed scope and decisions

| Decision | Status | Rationale |
|---|---|---|
| Two independently deliverable phases with a CV update after each | Agreed | Show data and analytics engineering before the AI milestone |
| Develop in WSL2 (Ubuntu), not native Windows | Agreed | Avoids the unofficial `winutils.exe` dependency and is closer to Linux production |
| PySpark owns Bronze/Silver processing | Agreed | Core Spark learning goal |
| dbt Core + dbt-duckdb owns Gold models and metrics | Agreed | SQL modeling, tests, metadata and lineage |
| Neo4j knowledge graph for schema linking and join paths | Agreed | Practice building a knowledge graph for Text-to-SQL |
| One LangGraph workflow (understand, query, verify) with bounded repair, not multiple agents | Agreed | Simpler to debug, lower latency and token cost |
| Offline, human-approved improvement loop based on traces and a fixed evaluation set | Agreed | The agent must not change itself at run time |
| Cloud tracing (for example LangSmith) only with synthetic data | Agreed | Query results from licensed data must not leave the machine |
| Streamlit chatbot as the demo interface (localhost) | Agreed | Easy to demonstrate |
| Public repository content uses no licensed data | Agreed | Freddie Mac data terms |
| Use 2025 originations only, loaded in two batches (Q1–Q2, then Q3–Q4) | Agreed | Focus is data warehouse, BI and AI agent skills, not modeling |

Whether to add more years for performance experiments will be decided at 1E. No benchmark outcome exists yet.

## 3. Environment, data and contracts

| Item | Current value |
|---|---|
| Host | Windows 11; Intel Core Ultra 7 255HX (20 cores); 31.4 GB RAM; 370 GB free on the system drive |
| Development OS | Ubuntu 26.04.1 LTS on WSL2; 20 cores; 15 GiB RAM available to WSL |
| Java | OpenJDK 17.0.21.1 |
| Python | 3.11.18 (virtual environment managed by uv) |
| Spark | PySpark 4.1.4, local mode; py4j 0.10.9.9 |
| Docker | 29.10.1 (host), intended for Neo4j |
| Neo4j, DuckDB, dbt, dbt-duckdb, LangGraph | Not installed for this project |
| Official dataset | Freddie Mac Single-Family Loan-Level Dataset |
| Terms of use | Version effective November 2025 reviewed; local use only, no redistribution of data |
| Files received | `historical_data_2025.zip`, downloaded 2026-12-23; checksum in the data card |
| Rows | 1,089,512 loans; 11,335,540 loan-months; about 1.46 GB raw text |
| Field counts | 31 (origination) and 35 (performance), matching the July 2026 file layout |
| Coverage, codes, compression | Not measured |
| Grain | Proposed: one loan; one loan-month. Key uniqueness not yet verified |
| Silver schema, partition layout, Gold and metric contracts | Pending |
| LLM provider and data permissions | Pending Phase 2 |

## 4. Task tracker

| ID | Task | Hours planned | State | Evidence / expected output |
|---|---|---:|---|---|
| 1A | Setup, data feasibility, small RDD exercise | 3 | VERIFIED | `requirements.txt`, `exercises/01_rdd_basics.py`, `docs/data_card.md` |
| 1B | Bronze ingestion, manifest, replay-safe intake | 3.5 | NOT_STARTED | Pipeline modules and reconciliation |
| 1C | Silver cleaning, joins, windows, temporal features | 4 | NOT_STARTED | Curated Parquet, contract and temporal checks |
| 1D | dbt-duckdb Gold, marts, tests and docs | 4 | NOT_STARTED | dbt build results, lineage, metric contract |
| 1E | Three controlled performance experiments | 4 | NOT_STARTED | Benchmark report with plans and Spark UI evidence |
| 1F | Phase 1 release review and CV update | 1.5 | NOT_STARTED | README, `docs/cv_phase_1.md` |
| 2A | Neo4j knowledge graph and metric catalog | 4 | NOT_STARTED | Graph built from dbt metadata and approved metrics |
| 2B | LangGraph workflow and SQL guardrails | 5 | NOT_STARTED | Agent and safety checks |
| 2C | Evaluation (about 20 questions) and improvement loop | 3 | NOT_STARTED | Evaluation report |
| 2D | Streamlit chatbot, documentation, final CV | 3 | NOT_STARTED | Demo, `docs/cv_final.md` |

States: NOT_STARTED, IN_PROGRESS, BLOCKED, VERIFIED, DEFERRED. Nothing is marked VERIFIED without evidence.

## 5. Benchmark and test evidence

| ID | Check | Measured result | State |
|---|---|---|---|
| Exercise 01 | Delinquent loan-months per state on 6 synthetic loans, RDD and DataFrame API | CA 2, NY 1, TX 5 from both; matches a hand count | Run successfully |
| EXP-A | Text versus Parquet | Not measured | NOT_STARTED |
| EXP-B | Partitioned versus unpartitioned reads | Not measured | NOT_STARTED |
| EXP-C | Join and shuffle strategy | Not measured | NOT_STARTED |
| Pipeline, model and agent checks | | Not executed | NOT_STARTED |

Observation from Exercise 01 (Spark UI): four jobs; the RDD `reduceByKey` job has two stages separated by a shuffle. The DataFrame plan shown by `explain()` is the initial AQE plan; the final executed plan has not been inspected yet.

## 6. dbt and agent artifacts

None created. Mock-only outcomes will never be reported as live LLM accuracy.

## 7. Repository files and publication status

- Files: `.gitignore`, `requirements.txt`, `exercises/01_rdd_basics.py`, `docs/data_card.md`, `PROJECT_STATUS.md`.
- Excluded on purpose: the private project instructions file, the virtual environment, data and secrets.
- Remote: pushed to GitHub (`HoangQuan2802/mortgage-risk-smart-bi`), intended to stay private until a Phase 1 review.

## 8. Open risks

1. Freddie Mac terms forbid giving the data or derived products to third parties; public research results must be non-commercial and must not allow the data to be recreated. Review before making the repository public.
2. Source schemas, codes, coverage and grain must be validated before freezing Silver and metric definitions.
3. WSL currently receives about half of the host RAM; raise the limit only if a workload needs it.
4. Replay and partition overwrite logic must not lose or duplicate data.
5. The data is small enough for single-machine tools; Spark usage is a learning goal and must be described as local mode, not a cluster.
6. 2025 loans have short histories, so delinquency cases may be rare; synthetic fixtures must cover them.

## 9. CV checkpoints

| Milestone | Expected file | Verified claims | State |
|---|---|---|---|
| Phase 1 | `docs/cv_phase_1.md` | None yet | NOT_STARTED |
| Phase 2 | `docs/cv_final.md` | None yet | NOT_STARTED |

## 10. Exact next step

Phase 1B: define explicit schemas for both file types from the official layout, then read batch 1 (2025 Q1 and Q2) with PySpark and write Bronze Parquet with load metadata. Check that output row counts equal the source row counts.
