# Data Card — Freddie Mac Single-Family Loan-Level Dataset (2025 originations)

## Source and terms

- Provider: Freddie Mac, [Single-Family Loan-Level Dataset](https://www.freddiemac.com/research/datasets/sf-loanlevel-dataset), downloaded through the registered Clarity portal.
- Terms: [dataset terms and conditions](https://capitalmarkets.freddiemac.com/crt/docs/pdfs/fre_terms_conditions_sflld.pdf), version effective November 2025 (last updated 2025-11-03).
- Population: fully amortizing, fully documented 30-year fixed-rate mortgages purchased or guaranteed by Freddie Mac. It does not represent all US mortgages.
- File layout: [official file layout, July 2026](https://www.freddiemac.com/fmac-resources/research/pdf/file_layout_july_2026.xlsx).

### How this project handles the data

- Raw and derived loan-level data stay on the local machine and are never committed (`/data/` is ignored by Git).
- No attempt is made to identify borrowers or to link the data with other sources.
- Real rows and query results are not sent to external LLM or tracing services.
- Public demonstrations use synthetic data.

## Acquisition

| Item | Value |
|---|---|
| Archive | `historical_data_2025.zip` (about 165 MB) |
| SHA-256 | `1385e390d17114837d905202d42050ceb26c8670f12b70cbd0810f309af4c103` |
| Downloaded | 2026-12-23 |
| Contents | Four quarterly zips (Q1 to Q4), each with one origination and one performance text file |

## Files

Pipe-delimited text without a header row.

| Quarter | Origination rows (loans) | Performance rows (loan-months) | Origination size | Performance size |
|---|---:|---:|---:|---:|
| 2025 Q1 | 210,933 | 3,121,645 | 26.9 MB | 363.4 MB |
| 2025 Q2 | 268,133 | 3,315,552 | 34.0 MB | 385.4 MB |
| 2025 Q3 | 289,655 | 2,749,189 | 36.5 MB | 319.9 MB |
| 2025 Q4 | 320,791 | 2,149,154 | 40.4 MB | 249.5 MB |
| **Total** | **1,089,512** | **11,335,540** | **137.8 MB** | **1,318.2 MB** |

Every origination row has 31 fields and every performance row has 35 fields, which matches the official layout.

## Load plan

- Batch 1: 2025 Q1 and Q2.
- Batch 2: 2025 Q3 and Q4, used to check that adding data neither duplicates nor loses rows.

## Key fields

| File | Field (position) |
|---|---|
| Origination | Classic FICO (1), Original DTI (10), Original UPB (11), Original LTV (12), Property State (17), Loan Identifier (20) |
| Performance | Loan Identifier (1), Period (2), Current Actual UPB (3), Current Loan Delinquency Status (4) |

## Profiling results

- Keys: `loan_id` is unique (1,089,512 loans); `(loan_id, reporting month)` is unique (11,335,540 rows); no empty keys.
- Relationship: every monthly row has an origination row. 125 loans have no monthly row yet.
- The quarter inside each loan identifier matches the quarter of its file.
- Reporting months run from January 2025 to June 2026.

### Delinquency status

Meanings follow the [General User Guide](https://www.freddiemac.com/fmac-resources/research/pdf/user_guide.pdf), Release 48 (October 2026): `00` current or under 30 days, `01` 30–59 days, `02` 60–89 days and so on; `RA` REO acquisition; `XX` not available.

| Measure | Loan-months |
|---|---:|
| `XX` (not available) | 337,239 |
| `RA` | 64 |
| 30 days or more past due | 59,369 (about 0.54% of rows with a numeric status) |
| 90 days or more past due | 9,006 (about 0.08%) |

- All `XX` rows have loan age 0 and are dated before the first payment month (earliest: September 2025).
- Another 624,650 rows before the first payment month are reported as `00`. The guide notes that for periods up to September 2025, `00` could also mean "before the first payment date". Whether such rows belong in a delinquency denominator is a Gold-layer metric decision.
- These are shares of loan-months, not rates of loans.

### "Not available" codes

Converted to NULL in Silver, per column, as documented in the guide: `9999` (credit score); `999` (LTV, CLTV, DTI, mortgage insurance); `99` (units, borrowers, property type); `9` (loan purpose, occupancy, channel, first-time buyer). In the data, 422 loans lack a credit score and 13 lack a DTI ratio.

## Silver tables

| Table | Grain | Content |
|---|---|---|
| `silver/loans` | one loan | Typed origination attributes |
| `silver/monthly` | one loan and reporting month | Typed balances and status, explicit flags (unknown, REO, terminated, before first payment) and past-only history columns |

## Not yet verified

- Meaning and counts of zero balance codes in business metrics.
- Estimated loan-to-value is not used.

## Known limitations

- Current actual UPB is rounded to the nearest USD 1,000 for loans aged six months or less (unmodified loans with a balance above USD 500), according to the guide. This affects balance metrics on such recent data.

- Recent originations have short histories (about 10 monthly rows per loan on average), so serious delinquency is rare and long-horizon vintage comparisons are not possible.
- About 1.46 GB of raw text is enough to build the pipeline and warehouse, but small for performance experiments on a machine with 15 GiB available to WSL.
- Temporal delinquency logic will be checked with synthetic fixtures that cover the cases the real data may lack.
