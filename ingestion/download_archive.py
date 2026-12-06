"""Download monthly Parquet files from the DB historical archive on Hugging Face.

Examples:
    python -m ingestion.download_archive --last 3
    python -m ingestion.download_archive --months 2026-09 2026-10
    python -m ingestion.download_archive --list
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download

REPO_ID = "piebro/deutsche-bahn-data"
REPO_TYPE = "dataset"
REMOTE_DIR = "monthly_processed_data"
FILE_RE = re.compile(rf"^{REMOTE_DIR}/data-(\d{{4}}-\d{{2}})\.parquet$")

log = logging.getLogger("download_archive")


def default_raw_dir() -> Path:
    return Path(os.getenv("DATA_DIR", "data")) / "raw" / "archive"


def available_months() -> list[str]:
    """Return all months (YYYY-MM) present in the archive, oldest first."""
    entries = HfApi().list_repo_tree(REPO_ID, path_in_repo=REMOTE_DIR, repo_type=REPO_TYPE)
    return sorted(m.group(1) for e in entries if (m := FILE_RE.match(e.path)))


def is_valid_parquet(path: Path) -> bool:
    """True if the file exists and its Parquet footer can be read (catches empty or cut-off files)."""
    if not path.is_file() or path.stat().st_size == 0:
        return False
    try:
        pq.ParquetFile(path)
    except (pa.ArrowInvalid, OSError):
        return False
    return True


def download_month(month: str, out_dir: Path, force: bool = False) -> Path:
    """Download one month to out_dir/data-YYYY-MM.parquet. Skips files that are already valid."""
    target = out_dir / f"data-{month}.parquet"
    if not force and is_valid_parquet(target):
        log.info("skip %s (already at %s)", month, target)
        return target
    if target.exists():
        log.warning("%s is empty or broken, downloading again", target)

    out_dir.mkdir(parents=True, exist_ok=True)
    staging = out_dir / ".hf"
    log.info("downloading %s ...", month)
    path = Path(
        hf_hub_download(
            repo_id=REPO_ID,
            repo_type=REPO_TYPE,
            filename=f"{REMOTE_DIR}/data-{month}.parquet",
            local_dir=staging,
            force_download=force,
        )
    )
    if not is_valid_parquet(path):
        raise RuntimeError(f"downloaded file for {month} is not valid Parquet: {path}")

    path.replace(target)
    shutil.rmtree(staging, ignore_errors=True)
    log.info("saved %s (%.1f MB)", target, target.stat().st_size / 1e6)
    return target


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--last", type=int, help="download the N most recent months")
    group.add_argument("--months", nargs="+", help="months to download, as YYYY-MM")
    group.add_argument("--list", action="store_true", help="list available months and exit")
    parser.add_argument("--out", type=Path, default=default_raw_dir(), help="output folder")
    parser.add_argument("--force", action="store_true", help="re-download existing files")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    for noisy in ("httpx", "huggingface_hub"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    months = available_months()

    if args.list:
        print("\n".join(months))
        return

    if args.last:
        wanted = months[-args.last :]
    else:
        missing = sorted(set(args.months) - set(months))
        if missing:
            parser.error(f"not in archive: {', '.join(missing)}")
        wanted = sorted(args.months)

    for month in wanted:
        download_month(month, args.out, force=args.force)


if __name__ == "__main__":
    main()
