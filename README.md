# Retail Sales Data Engineering & Analytics Pipeline

A local batch ETL pipeline that turns a messy retail CSV into a validated SQLite table with an audit trail.
The dataset is **synthetic**, with defects injected on purpose.

## Business problem
Sales exports arrive with mixed date formats, currency symbols, blanks, impossible values and re-sent lines.
Totalling them directly gives wrong revenue. The pipeline repairs what is unambiguous, quarantines what is not,
and loads the rest so that reruns do not double count.

## Architecture
```mermaid
flowchart LR
    A[raw_sales.csv] --> B[Extract<br/>file and schema checks]
    B --> C[Standardise<br/>types, dates, casing]
    C --> D{Valid?}
    D -- no --> Q[(rejected_records<br/>+ CSV)]
    D -- yes --> E{Latest for<br/>business key?}
    E -- no --> Q
    E -- yes --> F[Derive revenue]
    F --> G[(fact_sales<br/>UPSERT + integrity checks)]
    G --> H[SQL analytics, charts]
    B -. every run .-> L[(etl_run_log)]
    G --> R[JSON quality report]
```

## Stack
Python 3.10+, pandas, NumPy, SQLite, SQL, logging, JSON, Matplotlib (optional), pytest.

## Run
```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python etl_pipeline.py --charts
python -m pytest -q
```
Paths are configurable: `--input`, `--db`, `--reports`, `--log`. Defaults are relative to the project folder.
A database created by the earlier version of this project is refused; delete it or pass a new `--db`.

Run the SQL by opening `retail_sales.db` in DB Browser for SQLite and pasting from `sql/analytics_queries.sql`.

## Project structure
```
etl_pipeline.py              pipeline
data/raw_sales.csv           input with injected defects (529 records)
data/raw_sales_original.csv  earlier, near-clean file it is derived from
tools/add_imperfections.py   seeded defect generator
sql/analytics_queries.sql    12 queries
tests/test_pipeline.py       pytest suite
docs/INTERVIEW_PREP.md       CV bullets, Q&A, walkthrough
reports/  logs/              outputs
```

## ETL workflow
1. **Extract:** check the file exists, every row has the right field count, and required columns are present;
   standardise headers; record each row's position.
2. **Transform:** standardise, validate, de-duplicate, derive revenue, reconcile row counts.
3. **Load:** one transaction for upsert, quarantine, integrity checks and audit update. Any failure rolls back
   the data and marks the run `FAILED`.
4. **Report:** JSON metrics and rejected-row CSV, written after commit.

## Database schema
| Table | Grain / key | Main columns |
|---|---|---|
| `fact_sales` | one order line; PK `(order_id, product_id)` | order_date, customer_id, product, category, quantity, unit_price, discount_pct, region, sales_channel, gross_sales, discount_amount, net_revenue, source_file, source_record, run_id → etl_run_log |
| `rejected_records` | one excluded source row; PK `(source_sha256, source_record)` | raw_record (JSON), rejection_reason, run_id → etl_run_log |
| `etl_run_log` | one run | status, timestamps, file hash, row counts, inserted/updated, duration, error_message |

Indexes: order_date, category, customer_id, product_id, region.

## Data-quality rules
| Field | Repaired | Rejected |
|---|---|---|
| IDs, product, category | trim, collapse spaces, case (IDs upper, category title) | blank |
| order_date | `YYYY-MM-DD`, `YYYY/MM/DD`, `DD/MM/YYYY`, `DD-MM-YYYY`, `DD Mon YYYY` | unparseable, impossible, future (UTC date) |
| quantity | thousands commas | not a whole number in 1–100 |
| unit_price | `₹`, commas | blank, text, infinite, negative |
| discount_pct | `%`; blank → 0 | non-numeric, outside 0–100 |
| region, sales_channel | case, spacing; blank → `Unknown` | unrecognised value |
| (order_id, product_id) | later row wins | earlier row logged as `duplicate_exact` or `duplicate_conflicting` |

Calculations: `gross = quantity × unit_price`, `discount = gross × pct / 100`, `net = gross − discount`.

## Sample output (from a run on the bundled file)
| Metric | Value |
|---|---|
| Source records | 529 |
| Loaded | 449 |
| Rejected as invalid | 51 (9.64%) |
| Superseded duplicates | 29 (8 with conflicting values) |
| Gross sales | ₹2,678,951.36 |
| Discounts | ₹238,812.34 |
| Net revenue | ₹2,440,139.02 |
| Second run of same file | 0 inserted, 0 updated, 449 unchanged |

529 = 449 + 51 + 29.

## SQL examples
Month-on-month change:
```sql
WITH monthly AS (
  SELECT substr(order_date,1,7) AS m, SUM(net_revenue) AS revenue FROM fact_sales GROUP BY m)
SELECT m, revenue, revenue - LAG(revenue) OVER (ORDER BY m) AS change FROM monthly;
```
On this data: category share is Home 49.7%, Electronics 33.0%, Lifestyle 16.0%, Stationery 1.3%.
These describe synthetic data and are not business findings.

## Design decisions
- **Reject rather than guess:** out-of-range discounts and fractional quantities are not silently "fixed".
- **Day-first dates:** `05/01/2025` is 5 January. A US-format source would need a different rule.
- **Idempotency:** the upsert only updates rows whose business values differ.
- **Quarantine snapshot:** rerunning a file replaces its quarantine rows; counts per run stay in `etl_run_log`.
- **Single module:** small enough to read in one sitting.

## Limitations
- Local, batch, single file, single writer. No orchestration, cloud or incremental extraction.
- Money is stored as floating point; a financial system should use integer paise or `DECIMAL`.
- The last file loaded wins for a key, even if it is older data.
- A previously loaded line stays if a later file sends it invalid or omits it.
- One flat fact table; no dimension tables.
- The whole file is held in memory.
- If report writing fails, the data is already committed.
- Tested on Python 3.13 and pandas 3.0 only; 3.10 and pandas 2.x are allowed by the code's intent but untested.
