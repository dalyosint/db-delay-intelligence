"""Tests for ingestion.upload_to_volume with a fake Databricks client (no network)."""

from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from databricks.sdk.errors import NotFound

from ingestion import upload_to_volume as up

VOLUME = "/Volumes/workspace/db_bronze/raw"


class FakeFiles:
    """In-memory stand-in for WorkspaceClient().files."""

    def __init__(self):
        self.store: dict[str, int] = {}  # remote path -> size
        self.uploads: list[str] = []
        self.sources: list[Path] = []

    def get_metadata(self, path):
        if path not in self.store:
            raise NotFound("missing")
        return SimpleNamespace(content_length=self.store[path])

    def create_directory(self, path):
        pass

    def upload_from(self, path, source, overwrite=None):
        self.uploads.append(path)
        self.sources.append(Path(source))
        self.store[path] = Path(source).stat().st_size


TIMES = [datetime(2026, 11, 14, 8, 23), datetime(2026, 11, 14, 9, 5)]


def _write_month(path: Path, month: str) -> None:
    """Small file shaped like the archive: nanosecond timestamps, as on Hugging Face."""
    table = pa.table(
        {
            "id": [f"{month}-a", f"{month}-b"],
            "time": pa.array(TIMES, type=pa.timestamp("ns")),
            "delay_in_min": pa.array([3, 0], type=pa.int32()),
        }
    )
    pq.write_table(table, path)


@pytest.fixture
def client():
    return SimpleNamespace(files=FakeFiles())


@pytest.fixture
def raw_dir(tmp_path):
    for month in ["2026-10", "2026-11"]:
        _write_month(tmp_path / f"data-{month}.parquet", month)
    (tmp_path / "notes.txt").write_text("ignored")
    return tmp_path


def run(raw_dir, client, *extra):
    return up.main(["--src", str(raw_dir), "--volume", VOLUME, *extra], client=client)


def test_local_months_finds_only_monthly_files(raw_dir):
    assert list(up.local_months(raw_dir)) == ["2026-10", "2026-11"]


def test_uploads_to_archive_folder(raw_dir, client):
    assert run(raw_dir, client, "--months", "2026-11") == {"2026-11": "uploaded"}
    assert client.files.uploads == [f"{VOLUME}/archive/data-2026-11.parquet"]


def test_second_run_skips_files_with_same_size(raw_dir, client):
    run(raw_dir, client, "--all")
    assert run(raw_dir, client, "--all") == {"2026-10": "skipped", "2026-11": "skipped"}
    assert len(client.files.uploads) == 2


def test_force_uploads_again(raw_dir, client):
    run(raw_dir, client, "--all")
    assert run(raw_dir, client, "--all", "--force") == {"2026-10": "uploaded", "2026-11": "uploaded"}


def test_dry_run_uploads_nothing(raw_dir, client):
    assert run(raw_dir, client, "--all", "--dry-run") == {"2026-10": "dry-run", "2026-11": "dry-run"}
    assert client.files.uploads == []


def test_month_not_downloaded_is_rejected(raw_dir, client):
    with pytest.raises(SystemExit):
        run(raw_dir, client, "--months", "2026-01")


def test_broken_local_file_is_refused(raw_dir, client):
    (raw_dir / "data-2026-11.parquet").write_bytes(b"")
    with pytest.raises(ValueError, match="not valid Parquet"):
        run(raw_dir, client, "--months", "2026-11")
    assert client.files.uploads == []


def test_uploaded_copy_has_microsecond_timestamps(raw_dir, client):
    run(raw_dir, client, "--months", "2026-11")
    uploaded = pq.read_table(client.files.sources[0])
    assert uploaded.schema.field("time").type == pa.timestamp("us")
    assert uploaded.column("time").to_pylist() == TIMES
    assert uploaded.column("id").to_pylist() == ["2026-11-a", "2026-11-b"]


def test_downloaded_file_is_left_untouched(raw_dir, client):
    run(raw_dir, client, "--months", "2026-11")
    original = pq.read_schema(raw_dir / "data-2026-11.parquet")
    assert original.field("time").type == pa.timestamp("ns")
    assert client.files.sources[0].parent == raw_dir / "spark"


def test_conversion_refuses_to_drop_real_nanoseconds(tmp_path):
    src = tmp_path / "data-2026-11.parquet"
    pq.write_table(pa.table({"time": pa.array([1_000_000_001], type=pa.timestamp("ns"))}), src)
    with pytest.raises(pa.ArrowInvalid):
        up.prepare_for_spark(src, tmp_path / "spark")
