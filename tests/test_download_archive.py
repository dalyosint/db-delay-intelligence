"""Tests for ingestion.download_archive (no network)."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import download_archive as da

MONTHS = ["2026-08", "2026-09", "2026-10", "2026-11"]


@pytest.fixture
def calls(monkeypatch):
    """Fake the Hugging Face listing and record which months get downloaded."""
    downloaded: list[str] = []
    monkeypatch.setattr(da, "available_months", lambda: MONTHS)
    monkeypatch.setattr(da, "download_month", lambda m, out, force=False: downloaded.append(m))
    return downloaded


def test_file_regex_matches_monthly_files_only():
    assert da.FILE_RE.match("monthly_processed_data/data-2026-11.parquet").group(1) == "2026-11"
    assert da.FILE_RE.match("monthly_processed_data_plan/data-2026-11.parquet") is None
    assert da.FILE_RE.match("raw_data/year=2026/x.parquet") is None


def test_last_n_picks_most_recent_months(calls, tmp_path):
    da.main(["--last", "2", "--out", str(tmp_path)])
    assert calls == ["2026-10", "2026-11"]


def test_explicit_months_are_sorted(calls, tmp_path):
    da.main(["--months", "2026-11", "2026-08", "--out", str(tmp_path)])
    assert calls == ["2026-08", "2026-11"]


def test_unknown_month_is_rejected(calls, tmp_path):
    with pytest.raises(SystemExit):
        da.main(["--months", "1999-01", "--out", str(tmp_path)])
    assert calls == []


def _write_parquet(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"id": ["a", "b"]}), path)


def test_valid_existing_file_is_not_downloaded_again(monkeypatch, tmp_path: Path):
    existing = tmp_path / "data-2026-11.parquet"
    _write_parquet(existing)

    def boom(**kwargs):
        raise AssertionError("should not download")

    monkeypatch.setattr(da, "hf_hub_download", boom)
    assert da.download_month("2026-11", tmp_path) == existing


def test_empty_existing_file_is_downloaded_again(monkeypatch, tmp_path: Path):
    target = tmp_path / "data-2026-11.parquet"
    target.write_bytes(b"")  # what an interrupted download leaves behind

    def fake_download(**kwargs):
        p = Path(kwargs["local_dir"]) / kwargs["filename"]
        _write_parquet(p)
        return str(p)

    monkeypatch.setattr(da, "hf_hub_download", fake_download)
    assert da.download_month("2026-11", tmp_path) == target
    assert da.is_valid_parquet(target)
    assert not (tmp_path / ".hf").exists()


def test_is_valid_parquet_rejects_garbage(tmp_path: Path):
    bad = tmp_path / "bad.parquet"
    bad.write_bytes(b"not parquet")
    assert not da.is_valid_parquet(bad)
    assert not da.is_valid_parquet(tmp_path / "missing.parquet")
