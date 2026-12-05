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
from pathlib import Path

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
    files = HfApi().list_repo_files(REPO_ID, repo_type=REPO_TYPE)
    return sorted(m.group(1) for f in files if (m := FILE_RE.match(f)))


def download_month(month: str, out_dir: Path, force: bool = False) -> Path:
    """Download one month to out_dir/data-YYYY-MM.parquet. Skips existing files."""
    target = out_dir / f"data-{month}.parquet"
    if target.exists() and not force:
        log.info("skip %s (already at %s)", month, target)
        return target

    out_dir.mkdir(parents=True, exist_ok=True)
    log.info("downloading %s ...", month)
    path = hf_hub_download(
        repo_id=REPO_ID,
        repo_type=REPO_TYPE,
        filename=f"{REMOTE_DIR}/data-{month}.parquet",
        local_dir=out_dir / ".hf",
    )
    Path(path).replace(target)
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
