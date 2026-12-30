from decimal import Decimal

import pytest

from lakehouse import pipeline, report, storage
from lakehouse.bronze import RAW_COLUMNS
from lakehouse.quality import BatchCounts, ReconciliationError
from lakehouse.sample_data import generate
from lakehouse.session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def folders(tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    return landing, tmp_path / "warehouse"


def write_csv(folder, name, *rows):
    lines = [",".join(RAW_COLUMNS), *rows]
    (folder / f"{name}.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")


def rows_by_id(spark, path):
    return {row.order_id: row for row in storage.read(spark, path).collect()}


def test_cleans_and_rejects(spark, folders):
    landing, warehouse = folders
    write_csv(
        landing,
        "day1",
        "A1,C1, Books ,2,10.50,COMPLETED,2026-01-01 10:00:00",
        "A2,C1,Books,-1,10.00,completed,2026-01-01 10:00:00",
        ",C1,Books,1,abc,completed,2026-01-01 10:00:00",
        "A3,C2,,1,5.00,pending,2026-01-01 10:00:00",
    )
    [counts] = pipeline.run(spark, landing, warehouse)

    assert (counts.bronze, counts.rejected, counts.silver) == (4, 2, 2)
    silver = rows_by_id(spark, warehouse / "silver_orders")
    assert silver["A1"].category == "books"
    assert silver["A1"].status == "completed"
    assert silver["A1"].amount == Decimal("21.00")
    assert silver["A3"].category == "unknown"
    reasons = {r._reject_reason for r in storage.read(spark, warehouse / "quarantine_orders").collect()}
    assert reasons == {"invalid quantity", "missing order_id; invalid unit_price"}


def test_keeps_latest_duplicate(spark, folders):
    landing, warehouse = folders
    write_csv(
        landing,
        "day1",
        "A1,C1,Books,1,10.00,pending,2026-01-01 09:00:00",
        "A1,C1,Books,1,10.00,completed,2026-01-01 11:00:00",
    )
    [counts] = pipeline.run(spark, landing, warehouse)
    assert counts.duplicates == 1
    assert rows_by_id(spark, warehouse / "silver_orders")["A1"].status == "completed"


def test_update_applies_but_late_old_data_does_not(spark, folders):
    landing, warehouse = folders
    write_csv(landing, "day1", "A1,C1,Books,1,10.00,pending,2026-01-01 09:00:00")
    pipeline.run(spark, landing, warehouse)
    write_csv(landing, "day2", "A1,C1,Books,1,10.00,completed,2026-01-02 09:00:00")
    pipeline.run(spark, landing, warehouse)
    write_csv(landing, "day3", "A1,C1,Books,1,10.00,cancelled,2026-01-01 08:00:00")
    pipeline.run(spark, landing, warehouse)

    silver = rows_by_id(spark, warehouse / "silver_orders")
    assert len(silver) == 1
    assert silver["A1"].status == "completed"


def test_rerun_does_nothing_new(spark, folders):
    landing, warehouse = folders
    generate(landing, days=2, rows_per_day=50)
    assert len(pipeline.run(spark, landing, warehouse)) == 2
    before = storage.read(spark, warehouse / "bronze_orders").count()
    assert pipeline.run(spark, landing, warehouse) == []
    assert storage.read(spark, warehouse / "bronze_orders").count() == before


def test_failed_batch_is_retried_without_duplicates(spark, folders, monkeypatch):
    landing, warehouse = folders
    generate(landing, days=1, rows_per_day=50)

    def crash(*args):
        raise RuntimeError("simulated crash")

    with monkeypatch.context() as patch:
        patch.setattr(storage, "upsert", crash)
        with pytest.raises(RuntimeError):
            pipeline.run(spark, landing, warehouse)

    [counts] = pipeline.run(spark, landing, warehouse)
    assert storage.read(spark, warehouse / "bronze_orders").count() == counts.bronze
    assert storage.read(spark, warehouse / "silver_orders").count() == counts.silver


def test_gold_matches_silver(spark, folders):
    landing, warehouse = folders
    write_csv(
        landing,
        "day1",
        "A1,C1,Books,2,10.00,completed,2026-01-01 10:00:00",
        "A2,C1,Books,1,5.00,completed,2026-01-01 12:00:00",
        "A3,C2,Home,1,99.00,cancelled,2026-01-01 12:00:00",
    )
    pipeline.run(spark, landing, warehouse)
    [row] = storage.read(spark, warehouse / "gold_daily_sales").collect()
    assert (row.category, row.orders, row.units, row.revenue) == ("books", 2, 3, Decimal("25.00"))


def test_wrong_columns_are_refused(spark, folders):
    landing, warehouse = folders
    (landing / "bad.csv").write_text("id,name\n1,x\n", encoding="utf-8")
    with pytest.raises(ValueError, match="expected columns"):
        pipeline.run(spark, landing, warehouse)


def test_reconciliation_catches_missing_rows():
    with pytest.raises(ReconciliationError):
        BatchCounts("b", bronze=10, rejected=1, duplicates=1, silver=7).check()


def test_report_page_uses_real_results(spark, tmp_path):
    results = report.collect_results(spark, tmp_path)
    assert [b["read"] for b in results["batches"]] == [1021, 1017, 1020]
    assert results["rerun_new_files"] == 0
    assert "__RESULTS__" not in report.render(results)
