"""Tests for ingestion.download_archive (no network)."""

from pathlib import Path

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


def test_existing_file_is_not_downloaded_again(monkeypatch, tmp_path: Path):
    existing = tmp_path / "data-2026-11.parquet"
    existing.write_bytes(b"x")

    def boom(**kwargs):
        raise AssertionError("should not download")

    monkeypatch.setattr(da, "hf_hub_download", boom)
    assert da.download_month("2026-11", tmp_path) == existing
