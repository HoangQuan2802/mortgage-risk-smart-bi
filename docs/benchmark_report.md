# Benchmark Report

Three controlled experiments on the 2025 data set, measured on 2026-12-25. All variants inside one experiment returned identical results; the programs stop with an error otherwise.

## Summary

| Experiment | Main finding |
|---|---|
| A. Text versus Parquet | Parquet used about 10 times less disk, read 24 times less data and was 1.8 times faster on a full aggregation |
| B. Folder layout | Partitioning by reporting month read 10 times less for one month, but doubled the disk size |
| C. Join and shuffle | Forced broadcast join was slower than sort-merge here; 2,000 shuffle partitions were far slower than 8 |

## Setup

| Item | Value |
|---|---|
| Machine | One laptop: Intel Core Ultra 7 255HX (20 cores), 31.4 GB RAM |
| Environment | Ubuntu 26.04.1 on WSL2, 15 GiB RAM for WSL, Java 17 |
| Spark | PySpark 4.1.4, `local[20]`, 4 GB driver memory. This is not a cluster. |
| Data | 11,335,540 loan-month rows, 1,089,512 loans |

## Method

- Each variant runs once as a warm-up, then three times. The table value is the median wall-clock time.
- Bytes read and shuffle bytes come from the Spark UI REST API.
- Vectored Parquet reads are disabled in the benchmark session. With them on, Spark's "input bytes" metric reported 1.05 MiB for a query whose two columns occupy about 48.8 MiB in the files. Run times did not change.

## A. Text versus Parquet

Same performance rows, every column as a string in both formats.

| Query | Format | Median time | Read |
|---|---|---:|---:|
| Aggregate all months | Pipe text | 1.09 s | 1,264.85 MiB |
| Aggregate all months | Parquet (Bronze) | 0.58 s | 52.89 MiB |
| Aggregate one month | Pipe text | 0.62 s | 1,264.85 MiB |
| Aggregate one month | Parquet (Bronze) | 0.19 s | 60.59 MiB |

Size on disk: 1,257.2 MiB of text, 128.9 MiB of Parquet (Bronze adds four lineage columns).

- Parquet reads only the needed columns. Text must be read and parsed in full.
- Reading 24 times less made the query only 1.8 times faster: at this size, computation and overhead dominate.
- Filtering one month did not reduce what Parquet read, because every origination-quarter folder contains all months.

## B. Folder layout

The same Silver rows written twice, with about the same number of files.

| | By origination quarter | By reporting month |
|---|---:|---:|
| Files | 69 | 70 |
| Size on disk | 63.3 MiB | 126.9 MiB |

| Query | Time: quarter / month | Read: quarter / month |
|---|---|---|
| One reporting month | 0.18 s / 0.13 s | 52.58 / 5.33 MiB |
| One origination quarter | 0.22 s / 0.20 s | 15.90 / 28.55 MiB |
| Everything | 0.30 s / 0.27 s | 46.99 / 45.84 MiB |

- Partition pruning is visible in the plan of the month layout: `PartitionFilters: [..., (reporting_month = 2026-06-01)]`.
- Time differences are a few hundredths of a second and are too small to rank the layouts.
- The month layout is about twice as large. A likely cause is that repeated values of one loan no longer sit in the same file; this was not verified.

**Decision: keep folders by origination quarter.** A quarter can be reloaded by overwriting one folder, and the data takes half the space. Revisit if the data grows by many years, where reading 10 times less would matter.

## C. Join strategy and shuffle partitions

### Join of monthly rows to loans (200 shuffle partitions)

| Variant | Planned join | Median time | Shuffle written |
|---|---|---:|---:|
| Sort-merge (AQE off) | `SortMergeJoin` | 0.86 s | 26.22 MiB |
| Broadcast hint (AQE off) | `BroadcastHashJoin` | 1.17 s | 0.07 MiB |
| Spark default (AQE on) | `BroadcastHashJoin` | 0.97 s | 0.07 MiB |

Broadcast removed almost all shuffle but was slower. A likely cause is that building and distributing a table of 1.09 million loans costs more than shuffling 26 MiB on one machine; this was not verified. On a multi-node cluster, where shuffle crosses the network, the result may differ.

### Group by loan, then count by worst status

| Shuffle partitions | Median time | Shuffle written |
|---|---:|---:|
| 8 (AQE off) | 0.20 s | 7.52 MiB |
| 200 (AQE off, Spark's default number) | 0.33 s | 7.72 MiB |
| 2,000 (AQE off) | 1.61 s | 9.68 MiB |
| Starting at 200 with AQE on | 0.25 s | 7.61 MiB |

With only a few MiB to shuffle, thousands of tiny tasks cost more in scheduling than they save. AQE came close to the best setting without manual tuning.

## Limitations

- One machine, warm operating system cache: the numbers reflect processing more than disk speed.
- Small data and short queries; three runs per variant. Differences below about 0.1 s should not be read as meaningful.
- Variants ran in a fixed order.
- The join plan names are the plans Spark intended before running. Spark UI screenshots are not stored in the repository.
- Results apply to this data, machine and Spark version.

## Reproduce

From the project root, after the Bronze and Silver layers are built:

```bash
PYTHONPATH=src python -m mortgage_risk.benchmark.exp_a_format
PYTHONPATH=src python -m mortgage_risk.benchmark.exp_b_layout
PYTHONPATH=src python -m mortgage_risk.benchmark.exp_c_join
```

Each program writes its measurements to `artifacts/benchmarks/` (not committed). Experiment B writes temporary copies to `data/benchmark/`.
