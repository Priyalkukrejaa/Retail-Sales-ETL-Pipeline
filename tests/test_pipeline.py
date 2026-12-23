import re
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import etl_pipeline as etl  # noqa: E402

BASE = dict(order_id="O1", order_date="2025-01-05", customer_id="C1", product_id="P1",
            product_name="Lamp", category="Home", quantity="2", unit_price="100",
            discount_pct="10", region="North", sales_channel="Store")


def frame(*overrides):
    return pd.DataFrame([BASE | o for o in overrides])


def run(tmp_path, source=ROOT / "data" / "raw_sales.csv"):
    return etl.run_pipeline(source, tmp_path / "s.db", tmp_path / "reports", tmp_path / "etl.log")


def query(tmp_path, sql):
    conn = sqlite3.connect(tmp_path / "s.db")
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


@pytest.mark.parametrize("text", ["2025-01-05", "2025/01/05", "05/01/2025", "05-01-2025", "5 Jan 2025"])
def test_accepted_date_formats(text):
    clean, _, _ = etl.transform_data(frame({"order_date": text}))
    assert clean.loc[0, "order_date"] == "2025-01-05"


@pytest.mark.parametrize("field,value,reason", [
    ("order_date", "31/02/2025", "invalid_order_date"),
    ("order_date", "2099-01-01", "future_order_date"),
    ("quantity", "0", "invalid_quantity"),
    ("quantity", "2.7", "invalid_quantity"),
    ("quantity", "101", "invalid_quantity"),
    ("unit_price", "inf", "invalid_unit_price"),
    ("unit_price", "-1", "invalid_unit_price"),
    ("unit_price", None, "invalid_unit_price"),
    ("discount_pct", "150", "invalid_discount"),
    ("discount_pct", "abc", "invalid_discount"),
    ("customer_id", "  ", "missing_customer_id"),
    ("region", "Atlantis", "unknown_region"),
])
def test_invalid_values_are_quarantined(field, value, reason):
    clean, quarantine, _ = etl.transform_data(frame({field: value}))
    assert clean.empty
    assert reason in quarantine.iloc[0]["rejection_reason"].split(";")


def test_formats_are_standardised_and_revenue_calculated():
    clean, _, _ = etl.transform_data(frame(
        {"order_id": " o1 ", "unit_price": "₹1,000.00", "discount_pct": "10%", "region": " NORTH "}))
    row = clean.iloc[0]
    assert (row.order_id, row.region) == ("O1", "North")
    assert (row.gross_sales, row.discount_amount, row.net_revenue) == (2000, 200, 1800)


def test_duplicates_keep_latest_and_are_tracked():
    clean, quarantine, metrics = etl.transform_data(frame({}, {}, {"quantity": "3"}, {"product_id": "P2"}))
    assert len(clean) == 2 and clean.loc[0, "quantity"] == 3
    assert metrics["duplicate_rows_removed"] == 2 and metrics["rejected_rows"] == 0
    assert list(quarantine["rejection_reason"]) == ["duplicate_exact", "duplicate_conflicting"]


def test_full_run_reconciles_and_rerun_changes_nothing(tmp_path):
    first = run(tmp_path)
    snapshot = query(tmp_path, "SELECT * FROM fact_sales ORDER BY order_id, product_id")
    second = run(tmp_path)
    assert first["source_rows"] == (first["loaded_rows"] + first["rejected_rows"]
                                    + first["duplicate_rows_removed"])
    assert second["rows_inserted"] == second["rows_updated"] == 0
    assert query(tmp_path, "SELECT * FROM fact_sales ORDER BY order_id, product_id") == snapshot
    held = first["rejected_rows"] + first["duplicate_rows_removed"]
    assert query(tmp_path, "SELECT COUNT(*) FROM rejected_records") == [(held,)]


def test_bundled_dataset_gives_expected_counts(tmp_path):
    """Hand-countable from tools/add_imperfections.py plus 4 bad rows and 1 copy already present."""
    m = run(tmp_path)
    assert (m["source_rows"], m["loaded_rows"], m["rejected_rows"],
            m["duplicate_rows_removed"]) == (529, 449, 51, 29)


def write_csv(path, *overrides):
    frame(*overrides).to_csv(path, index=False)
    return path


def test_corrected_row_is_updated_not_duplicated(tmp_path):
    run(tmp_path, write_csv(tmp_path / "a.csv", {}))
    result = run(tmp_path, write_csv(tmp_path / "b.csv", {"quantity": "5"}))
    assert (result["rows_inserted"], result["rows_updated"]) == (0, 1)
    assert query(tmp_path, "SELECT quantity, run_id FROM fact_sales") == [(5, 2)]


@pytest.mark.parametrize("content", [
    "order_id,order_date\nO1,2025-01-01\n",
    "",
    ",".join(BASE) + "\n" + ",".join(BASE.values()) + ",extra\n",
])
def test_bad_files_fail_and_are_audited(tmp_path, content):
    bad = tmp_path / "bad.csv"
    bad.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError):
        run(tmp_path, bad)
    assert query(tmp_path, "SELECT status FROM etl_run_log") == [("FAILED",)]


def test_failure_during_load_rolls_back(tmp_path, monkeypatch):
    def boom(conn):
        raise RuntimeError("forced")
    monkeypatch.setattr(etl, "check_integrity", boom)
    with pytest.raises(RuntimeError):
        run(tmp_path)
    assert query(tmp_path, "SELECT COUNT(*) FROM fact_sales") == [(0,)]
    assert query(tmp_path, "SELECT COUNT(*) FROM rejected_records") == [(0,)]
    assert query(tmp_path, "SELECT status FROM etl_run_log") == [("FAILED",)]


def test_every_sql_query_returns_rows(tmp_path):
    run(tmp_path)
    text = (ROOT / "sql" / "analytics_queries.sql").read_text(encoding="utf-8")
    statements = [s for s in re.split(r";\s*\n", re.sub(r"--[^\n]*", "", text)) if s.strip()]
    assert len(statements) == 12
    for statement in statements:
        assert query(tmp_path, statement), statement
