"""Tests for spark.bronze_stops, run with local Spark on a small fake sample."""

from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spark import bronze_stops as bronze


def _write_sample(folder: Path, month: str, ids: list[str]) -> Path:
    """Fake archive file with the columns that matter, microsecond times like the uploaded copy."""
    folder.mkdir(parents=True, exist_ok=True)
    n = len(ids)
    table = pa.table(
        {
            "station_name": ["München Hbf"] * n,
            "eva": ["8000261"] * n,
            "train_type": ["ICE"] * n,
            "delay_in_min": pa.array(range(n), type=pa.int32()),
            "time": pa.array([datetime(2026, 11, 14, 8, i % 60) for i in range(n)], pa.timestamp("us")),
            "id": ids,
        }
    )
    path = folder / f"data-{month}.parquet"
    pq.write_table(table, path)
    return path


@pytest.fixture
def source(tmp_path):
    src = tmp_path / "raw"
    _write_sample(src, "2026-10", ["a", "b"])
    _write_sample(src, "2026-11", ["c", "d", "d", "e"])  # "d" is duplicated
    return src


def test_to_bronze_dedupes_and_adds_columns(spark, source):
    df = bronze.to_bronze(bronze.read_month(spark, str(source), "2026-11"), "2026-11")
    rows = df.collect()

    assert sorted(r.id for r in rows) == ["c", "d", "e"]
    assert {r.source_month for r in rows} == {"2026-11"}
    assert all(r._source_file.endswith("data-2026-11.parquet") for r in rows)
    assert all(r._ingested_at is not None for r in rows)
    assert {"station_name", "delay_in_min", "time"} <= set(df.columns)


def test_bad_month_is_rejected(spark, source):
    df = bronze.read_month(spark, str(source), "2026-11")
    with pytest.raises(ValueError):
        bronze.to_bronze(df, "Nov-2026")


def test_local_run_writes_one_partition_per_month(spark, source, tmp_path):
    out = tmp_path / "bronze"
    written = bronze.run(spark, ["2026-11", "2026-10"], str(source), local_output=str(out))

    assert written == {"2026-10": 2, "2026-11": 3}
    assert sorted(p.name for p in out.iterdir() if p.is_dir()) == [
        "source_month=2026-10",
        "source_month=2026-11",
    ]
    assert spark.read.parquet(str(out)).count() == 5


def test_rerun_replaces_only_that_month(spark, source, tmp_path):
    out = str(tmp_path / "bronze")
    bronze.run(spark, ["2026-10", "2026-11"], str(source), local_output=out)

    _write_sample(source, "2026-11", ["c"])  # November file now has a single stop
    bronze.run(spark, ["2026-11"], str(source), local_output=out)

    counts = {
        r.source_month: r["count"] for r in spark.read.parquet(out).groupBy("source_month").count().collect()
    }
    assert counts == {"2026-10": 2, "2026-11": 1}


def test_cli_rejects_bad_month():
    with pytest.raises(SystemExit):
        bronze.main(["--months", "2026-13x"])
