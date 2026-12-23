"""
Retail Sales ETL Pipeline
Extracts raw CSV sales data, validates and transforms it, then loads it into SQLite.
Run: python etl_pipeline.py [--input CSV] [--db PATH] [--charts]
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

BASE_DIR = Path(__file__).resolve().parent
SCHEMA_VERSION = 2

REQUIRED_COLUMNS = {
    "order_id", "order_date", "customer_id", "product_id",
    "product_name", "category", "quantity", "unit_price"
}
OPTIONAL_COLUMNS = {"discount_pct", "region", "sales_channel"}
FINAL_COLUMNS = [
    "order_id", "order_date", "customer_id", "product_id", "product_name",
    "category", "quantity", "unit_price", "discount_pct", "region",
    "sales_channel", "gross_sales", "discount_amount", "net_revenue"
]
BUSINESS_KEY = ["order_id", "product_id"] 

# Accepted date layouts, tried in order. Slash/dash dates are read DAY first.
DATE_FORMATS = ["%Y-%m-%d", "%Y/%m/%d", "%d/%m/%Y", "%d-%m-%Y", "%d %b %Y"]
REGIONS = {v.lower(): v for v in ["North", "South", "East", "West", "Central"]}
CHANNELS = {v.lower(): v for v in ["Website", "Mobile App", "Store", "Marketplace"]}
MAX_QUANTITY = 100  # business rule: larger order lines are treated as entry errors

def configure_logging(log_file: Path) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(log_file, encoding="utf-8")],
        force=True,
    )

def normalise_column_name(name: str) -> str:
    name = str(name).strip().lower()
    name = re.sub(r"[^a-z0-9]+", "_", name)
    return name.strip("_")

def extract_csv(input_path: Path) -> pd.DataFrame:
    """Read the source CSV as text, check its shape and schema, and tag each record."""
    if not input_path.is_file():
        raise FileNotFoundError(f"Input file not found: {input_path}")

    # pandas can silently shift columns on ragged rows, so check field counts first.
    with open(input_path, newline="", encoding="utf-8-sig") as handle:
        reader = csv.reader(handle)
        header = next(reader, None)
        if header is None:
            raise ValueError("Source file is empty.")
        ragged = [reader.line_num for row in reader if row and len(row) != len(header)]
    if ragged:
        raise ValueError(f"Wrong number of fields on line(s): {ragged[:10]}")

    names = [normalise_column_name(c) for c in header]
    repeated = sorted({n for n in names if names.count(n) > 1})
    if repeated:
        raise ValueError(f"Columns collide after standardising names: {repeated}")
    missing = REQUIRED_COLUMNS - set(names)
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(sorted(missing))}")

    df = pd.read_csv(input_path, dtype=str, encoding="utf-8-sig")
    df.columns = names
    if df.empty:
        raise ValueError("Source file contains no records.")
    unexpected = [n for n in names if n not in REQUIRED_COLUMNS | OPTIONAL_COLUMNS]
    if unexpected:
        logging.warning("EXTRACT: unexpected columns not loaded: %s", unexpected)
    for col in sorted(OPTIONAL_COLUMNS - set(names)):
        logging.warning("EXTRACT: optional column missing, filled as blank: %s", col)
        df[col] = None
    # Position of the record in the file (header = 1), for traceability.
    df["source_record"] = np.arange(2, len(df) + 2)
    logging.info("EXTRACT: read %s rows from %s", len(df), input_path.name)
    return df


def clean_text(series: pd.Series) -> pd.Series:
    """Trim, collapse repeated spaces and turn blanks into nulls."""
    out = series.astype("string").str.strip().str.replace(r"\s+", " ", regex=True)
    return out.replace("", pd.NA)


def parse_dates(series: pd.Series) -> pd.Series:
    """Parse each value against an explicit allow-list of formats."""
    text = clean_text(series)
    parsed = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns]")
    for fmt in DATE_FORMATS:
        attempt = pd.to_datetime(text, format=fmt, errors="coerce")
        parsed = parsed.fillna(attempt)
    return parsed


def parse_number(series: pd.Series, strip: str) -> pd.Series:
    """Convert text to float after removing known symbols; bad or infinite -> NaN."""
    text = clean_text(series).str.replace(strip, "", regex=True)
    numbers = pd.to_numeric(text, errors="coerce").astype("float64")
    return numbers.where(np.isfinite(numbers))


def standardise_fields(raw: pd.DataFrame) -> pd.DataFrame:
    """Apply consistent types, casing and formats. No rows are removed here."""
    df = raw.copy()
    for col in ["order_id", "customer_id", "product_id"]:
        df[col] = clean_text(df[col]).str.upper()
    df["product_name"] = clean_text(df["product_name"])
    df["category"] = clean_text(df["category"]).str.title()
    for col, allowed in [("region", REGIONS), ("sales_channel", CHANNELS)]:
        text = clean_text(df[col])
        mapped = text.str.lower().map(allowed)
        # Blank -> "Unknown"; unrecognised text -> null, rejected by validation.
        df[col] = mapped.where(text.notna(), "Unknown")
    df["order_date"] = parse_dates(df["order_date"])
    df["quantity"] = parse_number(df["quantity"], ",")
    df["unit_price"] = parse_number(df["unit_price"], r"₹|,|\s")
    blank_discount = clean_text(df["discount_pct"]).isna()
    df["discount_pct"] = parse_number(df["discount_pct"], "%").mask(blank_discount, 0.0)
    return df


def rejection_reasons(df: pd.DataFrame) -> pd.Series:
    """Return a ';'-separated list of every broken rule for each row ('' if valid)."""
    today = pd.Timestamp(datetime.now(timezone.utc).date())
    qty, price, disc = df["quantity"], df["unit_price"], df["discount_pct"]
    rules = {f"missing_{c}": df[c].isna() for c in
             ["order_id", "customer_id", "product_id", "product_name", "category"]}
    rules.update({
        "invalid_order_date": df["order_date"].isna(),
        "future_order_date": df["order_date"] > today,
        "invalid_quantity": ~((qty > 0) & (qty <= MAX_QUANTITY) & (qty % 1 == 0)),
        "invalid_unit_price": ~(price >= 0),
        "invalid_discount": ~disc.between(0, 100),
        "unknown_region": df["region"].isna(),
        "unknown_sales_channel": df["sales_channel"].isna(),
    })
    flags = pd.DataFrame(rules, index=df.index).fillna(False).astype(bool)
    return flags.apply(lambda row: ";".join(flags.columns[row.to_numpy()]), axis=1)


def add_revenue_fields(df: pd.DataFrame) -> pd.DataFrame:
    """Derive the money columns from validated quantity, price and discount."""
    out = df.copy()
    out["quantity"] = out["quantity"].astype(int)
    out["unit_price"] = out["unit_price"].round(2)
    out["discount_pct"] = out["discount_pct"].round(2)
    out["gross_sales"] = (out["quantity"] * out["unit_price"]).round(2)
    out["discount_amount"] = (out["gross_sales"] * out["discount_pct"] / 100).round(2)
    out["net_revenue"] = (out["gross_sales"] - out["discount_amount"]).round(2)
    out["order_date"] = out["order_date"].dt.strftime("%Y-%m-%d")
    return out


def transform_data(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """
    Standardise, validate and de-duplicate. Every source row ends up either in the
    clean set or in quarantine (invalid or superseded duplicate) with a reason.
    Quarantined rows keep their ORIGINAL values.
    """
    if "source_record" not in raw.columns:
        raw = raw.assign(source_record=np.arange(2, len(raw) + 2))
    df = standardise_fields(raw)
    reasons = rejection_reasons(df)
    valid = df[reasons == ""]

    # Later rows win: a re-sent order line is treated as a correction.
    superseded = valid.duplicated(subset=BUSINESS_KEY, keep="last")
    repeated_exactly = valid.duplicated(subset=FINAL_COLUMNS[:11], keep="last")
    reasons.loc[valid.index[superseded]] = "duplicate_conflicting"
    reasons.loc[valid.index[superseded & repeated_exactly]] = "duplicate_exact"

    clean = add_revenue_fields(valid[~superseded])
    clean = clean[FINAL_COLUMNS + ["source_record"]].reset_index(drop=True)
    quarantine = raw[reasons != ""].assign(rejection_reason=reasons[reasons != ""])

    duplicates = int(superseded.sum())
    rejected = len(quarantine) - duplicates
    counts = quarantine["rejection_reason"].str.split(";").explode().value_counts()
    metrics = {
        "source_rows": len(raw),
        "valid_rows_before_deduplication": len(valid),
        "duplicate_rows_removed": duplicates,
        "conflicting_duplicates": int((superseded & ~repeated_exactly).sum()),
        "rejected_rows": rejected,
        "loaded_rows": len(clean),
        "rejection_rate_pct": round(rejected / len(raw) * 100, 2) if len(raw) else 0,
        "gross_sales_total": round(float(clean["gross_sales"].sum()), 2),
        "discount_total": round(float(clean["discount_amount"].sum()), 2),
        "net_revenue_total": round(float(clean["net_revenue"].sum()), 2),
        "rejections_by_reason": {str(k): int(v) for k, v in counts.items()},
        "missing_values_in_source": {
            c: int(clean_text(raw[c]).isna().sum())
            for c in sorted(REQUIRED_COLUMNS | OPTIONAL_COLUMNS)
        },
    }
    if len(raw) != len(clean) + rejected + duplicates:
        raise RuntimeError("Row reconciliation failed: rows were lost in transform.")
    logging.info("TRANSFORM: %s clean, %s rejected, %s duplicates removed",
                 len(clean), rejected, duplicates)
    return clean, quarantine, metrics

def create_database(conn: sqlite3.Connection) -> None:
    """Create tables and indexes. Refuses to run against an older schema."""
    conn.execute("PRAGMA foreign_keys = ON")
    version = conn.execute("PRAGMA user_version").fetchone()[0]
    existing = conn.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE name = 'fact_sales'").fetchone()[0]
    if existing and version != SCHEMA_VERSION:
        raise ValueError("Database was built by an older schema. Use a new --db path.")
    conn.executescript(f"""
    CREATE TABLE IF NOT EXISTS etl_run_log (
        run_id INTEGER PRIMARY KEY AUTOINCREMENT,
        started_at_utc TEXT NOT NULL,
        completed_at_utc TEXT,
        source_file TEXT NOT NULL,
        source_sha256 TEXT,
        status TEXT NOT NULL CHECK(status IN ('RUNNING', 'SUCCESS', 'FAILED')),
        source_rows INTEGER,
        loaded_rows INTEGER,
        rejected_rows INTEGER,
        duplicate_rows_removed INTEGER,
        rows_inserted INTEGER,
        rows_updated INTEGER,
        duration_seconds REAL,
        error_message TEXT
    );
    CREATE TABLE IF NOT EXISTS fact_sales (
        order_id TEXT NOT NULL,
        order_date TEXT NOT NULL,
        customer_id TEXT NOT NULL,
        product_id TEXT NOT NULL,
        product_name TEXT NOT NULL,
        category TEXT NOT NULL,
        quantity INTEGER NOT NULL CHECK(quantity > 0),
        unit_price REAL NOT NULL CHECK(unit_price >= 0),
        discount_pct REAL NOT NULL CHECK(discount_pct BETWEEN 0 AND 100),
        region TEXT NOT NULL,
        sales_channel TEXT NOT NULL,
        gross_sales REAL NOT NULL,
        discount_amount REAL NOT NULL,
        net_revenue REAL NOT NULL,
        source_file TEXT NOT NULL,
        source_record INTEGER NOT NULL,
        run_id INTEGER NOT NULL REFERENCES etl_run_log(run_id),
        PRIMARY KEY (order_id, product_id)
    );
    CREATE TABLE IF NOT EXISTS rejected_records (
        source_sha256 TEXT NOT NULL,
        source_record INTEGER NOT NULL,
        run_id INTEGER NOT NULL REFERENCES etl_run_log(run_id),
        raw_record TEXT NOT NULL,
        rejection_reason TEXT NOT NULL,
        rejected_at_utc TEXT NOT NULL,
        PRIMARY KEY (source_sha256, source_record)
    );
    CREATE INDEX IF NOT EXISTS idx_sales_date ON fact_sales(order_date);
    CREATE INDEX IF NOT EXISTS idx_sales_category ON fact_sales(category);
    CREATE INDEX IF NOT EXISTS idx_sales_customer ON fact_sales(customer_id);
    CREATE INDEX IF NOT EXISTS idx_sales_product ON fact_sales(product_id);
    CREATE INDEX IF NOT EXISTS idx_sales_region ON fact_sales(region);
    PRAGMA user_version = {SCHEMA_VERSION};
    """)
    conn.commit()


def check_integrity(conn: sqlite3.Connection) -> None:
    """Database-level checks, run before commit so a failure rolls the load back."""
    if conn.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
        raise RuntimeError("SQLite integrity_check failed.")
    if conn.execute("PRAGMA foreign_key_check").fetchall():
        raise RuntimeError("Foreign key check failed.")
    bad = conn.execute("""
        SELECT COUNT(*) FROM fact_sales
        WHERE ABS(gross_sales - quantity * unit_price) > 0.011
           OR ABS(net_revenue - (gross_sales - discount_amount)) > 0.011
    """).fetchone()[0]
    if bad:
        raise RuntimeError(f"{bad} rows fail the revenue reconciliation check.")


def start_run(conn: sqlite3.Connection, source_file: str) -> int:
    """Record the run before any work, so failures are auditable too."""
    with conn:
        cursor = conn.execute(
            "INSERT INTO etl_run_log (started_at_utc, source_file, status) VALUES (?, ?, 'RUNNING')",
            (datetime.now(timezone.utc).isoformat(), source_file))
    return int(cursor.lastrowid)


def load_data(conn: sqlite3.Connection, clean: pd.DataFrame, quarantine: pd.DataFrame,
              metrics: dict, run_id: int, source_file: str, source_hash: str,
              started: float) -> None:
    """
    Load in ONE transaction. New keys are inserted, changed rows updated and
    identical rows left untouched, so a re-run of the same file changes nothing.
    """
    columns = FINAL_COLUMNS + ["source_record", "source_file", "run_id"]
    values = [c for c in FINAL_COLUMNS if c not in BUSINESS_KEY]
    updates = ", ".join(f"{c}=excluded.{c}" for c in columns if c not in BUSINESS_KEY)
    changed = " OR ".join(f"fact_sales.{c} IS NOT excluded.{c}" for c in values)
    upsert = (f"INSERT INTO fact_sales ({', '.join(columns)}) "
              f"VALUES ({', '.join('?' * len(columns))}) "
              f"ON CONFLICT(order_id, product_id) DO UPDATE SET {updates} WHERE {changed}")
    rows = [(*row, source_file, run_id) for row in
            clean[FINAL_COLUMNS + ["source_record"]].astype(object).itertuples(index=False, name=None)]
    now = datetime.now(timezone.utc).isoformat()
    rejected = [
        (source_hash, int(r["source_record"]), run_id,
         json.dumps({k: (None if pd.isna(v) else v) for k, v in r.items()
                     if k not in ("source_record", "rejection_reason")}, ensure_ascii=False),
         r["rejection_reason"], now)
        for r in quarantine.to_dict("records")
    ]
    count = lambda: conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]

    with conn:
        before, changes_before = count(), conn.total_changes
        conn.executemany(upsert, rows)
        inserted = count() - before
        updated = conn.total_changes - changes_before - inserted
        # Replace this file's quarantine snapshot instead of appending copies.
        conn.execute("DELETE FROM rejected_records WHERE source_sha256 = ?", (source_hash,))
        conn.executemany("INSERT INTO rejected_records VALUES (?, ?, ?, ?, ?, ?)", rejected)
        check_integrity(conn)
        metrics.update(rows_inserted=inserted, rows_updated=updated,
                       rows_unchanged=len(clean) - inserted - updated,
                       duration_seconds=round(time.perf_counter() - started, 3))
        conn.execute("""
            UPDATE etl_run_log SET status='SUCCESS', completed_at_utc=?, source_sha256=?,
                source_rows=?, loaded_rows=?, rejected_rows=?, duplicate_rows_removed=?,
                rows_inserted=?, rows_updated=?, duration_seconds=? WHERE run_id=?""",
            (datetime.now(timezone.utc).isoformat(), source_hash, metrics["source_rows"],
             metrics["loaded_rows"], metrics["rejected_rows"], metrics["duplicate_rows_removed"],
             inserted, updated, metrics["duration_seconds"], run_id))
    logging.info("LOAD: run_id=%s committed (%s inserted, %s updated, %s unchanged)",
                 run_id, inserted, updated, metrics["rows_unchanged"])

def write_reports(metrics: dict, quarantine: pd.DataFrame, run_id: int, report_dir: Path) -> None:
    report_dir.mkdir(parents=True, exist_ok=True)
    payload = dict(metrics, generated_at_utc=datetime.now(timezone.utc).isoformat())
    (report_dir / f"quality_report_run_{run_id}.json").write_text(
        json.dumps(payload, indent=2), encoding="utf-8")
    if not quarantine.empty:
        quarantine.to_csv(report_dir / f"rejected_rows_run_{run_id}.csv",
                          index=False, encoding="utf-8")
    logging.info("REPORT: data quality report written to %s", report_dir.name)


def write_charts(db_path: Path, report_dir: Path) -> None:
    """Optional PNG charts of the loaded data (needs matplotlib)."""
    import matplotlib
    logging.getLogger("matplotlib").setLevel(logging.WARNING)
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    charts = {
        "monthly_revenue": "SELECT substr(order_date,1,7), SUM(net_revenue) FROM fact_sales GROUP BY 1 ORDER BY 1",
        "category_revenue": "SELECT category, SUM(net_revenue) FROM fact_sales GROUP BY 1 ORDER BY 2 DESC",
    }
    conn = sqlite3.connect(db_path)
    try:
        for name, query in charts.items():
            labels, values = zip(*conn.execute(query).fetchall())
            fig, ax = plt.subplots(figsize=(10, 4.5))
            ax.bar(labels, values)
            ax.set_title(name.replace("_", " ").title())
            ax.set_ylabel("Net revenue (INR)")
            ax.tick_params(axis="x", rotation=45)
            fig.tight_layout()
            fig.savefig(report_dir / f"{name}.png", dpi=120)
            plt.close(fig)
    finally:
        conn.close()


def run_pipeline(input_path: Path, db_path: Path, report_dir: Path, log_file: Path,
                 charts: bool = False) -> dict:
    configure_logging(log_file)
    started = time.perf_counter()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        create_database(conn)
        run_id = start_run(conn, input_path.name)
        try:
            raw = extract_csv(input_path)
            source_hash = hashlib.sha256(input_path.read_bytes()).hexdigest()
            clean, quarantine, metrics = transform_data(raw)
            metrics.update(run_id=run_id, source_file=input_path.name, source_sha256=source_hash)
            load_data(conn, clean, quarantine, metrics, run_id, input_path.name,
                      source_hash, started)
        except Exception as exc:
            with conn:
                conn.execute("""UPDATE etl_run_log SET status='FAILED', completed_at_utc=?,
                                error_message=? WHERE run_id=?""",
                             (datetime.now(timezone.utc).isoformat(),
                              f"{type(exc).__name__}: {exc}", run_id))
            raise
    finally:
        conn.close()
    # The data is committed at this point; reports are derived outputs.
    write_reports(metrics, quarantine, run_id, report_dir)
    if charts:
        write_charts(db_path, report_dir)
    logging.info("PIPELINE COMPLETE: run_id=%s in %ss", run_id, metrics["duration_seconds"])
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description="Retail sales ETL pipeline")
    parser.add_argument("--input", type=Path, default=BASE_DIR / "data" / "raw_sales.csv", help="Source CSV")
    parser.add_argument("--db", type=Path, default=BASE_DIR / "retail_sales.db", help="SQLite database")
    parser.add_argument("--reports", type=Path, default=BASE_DIR / "reports", help="Report directory")
    parser.add_argument("--log", type=Path, default=BASE_DIR / "logs" / "etl_pipeline.log", help="Log file")
    parser.add_argument("--charts", action="store_true", help="Also save PNG charts")
    args = parser.parse_args()
    try:
        result = run_pipeline(args.input, args.db, args.reports, args.log, args.charts)
        print("\nETL run summary")
        print(json.dumps(result, indent=2))
    except Exception as exc:
        logging.exception("Pipeline failed: %s", exc)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
