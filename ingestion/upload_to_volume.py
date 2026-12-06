"""Upload downloaded archive months from the laptop to the Unity Catalog volume.

Free Edition can't reach Hugging Face from Databricks, so files are downloaded
locally first (download_archive.py) and then copied to:

    /Volumes/workspace/db_bronze/raw/archive/data-YYYY-MM.parquet

Before upload, nanosecond timestamps are rewritten as microseconds, because
Spark/Databricks can't read nanosecond Parquet timestamps. The converted copy
is kept in data/raw/archive/spark/; the downloaded file is never changed.

A file is skipped when the remote copy already has the same size.
Auth comes from the Databricks CLI profile (DATABRICKS_CONFIG_PROFILE in .env).

Examples:
    python -m ingestion.upload_to_volume --all
    python -m ingestion.upload_to_volume --months 2026-11
    python -m ingestion.upload_to_volume --all --dry-run
"""

from __future__ import annotations

import argparse
import logging
import os
import re
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from dotenv import load_dotenv

from ingestion.download_archive import default_raw_dir, is_valid_parquet

LOCAL_RE = re.compile(r"^data-(\d{4}-\d{2})\.parquet$")
DEFAULT_VOLUME = "/Volumes/workspace/db_bronze/raw"

log = logging.getLogger("upload_to_volume")


def local_months(raw_dir: Path) -> dict[str, Path]:
    """Map month -> local file for every data-YYYY-MM.parquet in raw_dir."""
    if not raw_dir.is_dir():
        return {}
    return {m.group(1): p for p in sorted(raw_dir.iterdir()) if (m := LOCAL_RE.match(p.name))}


def remote_size(client: WorkspaceClient, path: str) -> int | None:
    """Size in bytes of a file in the volume, or None if it doesn't exist."""
    try:
        return client.files.get_metadata(path).content_length
    except NotFound:
        return None


def spark_compatible_schema(schema: pa.Schema) -> pa.Schema:
    """Same schema, but nanosecond timestamps become microseconds (Spark can't read nanos)."""
    fields = [
        f.with_type(pa.timestamp("us", tz=f.type.tz))
        if pa.types.is_timestamp(f.type) and f.type.unit == "ns"
        else f
        for f in schema
    ]
    return pa.schema(fields, metadata=schema.metadata)


def prepare_for_spark(src: Path, staging_dir: Path) -> Path:
    """Write a Spark-readable copy of src to staging_dir and return its path.

    Only the timestamp precision changes (ns -> us); train times are minute-precise,
    so no information is lost. The copy is reused if it is newer than src.
    """
    dst = staging_dir / src.name
    if is_valid_parquet(dst) and dst.stat().st_mtime >= src.stat().st_mtime:
        return dst

    source = pq.ParquetFile(src)
    target_schema = spark_compatible_schema(source.schema_arrow)
    if target_schema == source.schema_arrow:
        return src  # nothing to convert

    staging_dir.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(".parquet.tmp")
    log.info("converting %s to microsecond timestamps ...", src.name)
    with pq.ParquetWriter(tmp, target_schema, compression="zstd") as writer:
        for batch in source.iter_batches(batch_size=500_000):
            # safe=True raises if a value would actually lose sub-microsecond precision
            writer.write_batch(batch.cast(target_schema, safe=True))
    tmp.replace(dst)
    return dst


def upload_file(
    client: WorkspaceClient,
    local: Path,
    remote_dir: str,
    force: bool = False,
    dry_run: bool = False,
    staging_dir: Path | None = None,
) -> str:
    """Upload one file. Returns 'uploaded', 'skipped' or 'dry-run'."""
    if not is_valid_parquet(local):
        raise ValueError(f"{local} is empty or not valid Parquet; download it again first")

    remote = f"{remote_dir.rstrip('/')}/{local.name}"
    local = prepare_for_spark(local, staging_dir or local.parent / "spark")
    size = local.stat().st_size

    if not force and remote_size(client, remote) == size:
        log.info("skip %s (already in volume, %.1f MB)", remote, size / 1e6)
        return "skipped"

    if dry_run:
        log.info("would upload %s -> %s (%.1f MB)", local, remote, size / 1e6)
        return "dry-run"

    log.info("uploading %s -> %s (%.1f MB) ...", local, remote, size / 1e6)
    client.files.create_directory(remote_dir)
    client.files.upload_from(remote, str(local), overwrite=True)

    uploaded = remote_size(client, remote)
    if uploaded != size:
        raise RuntimeError(f"size mismatch after upload: local {size}, remote {uploaded}")
    log.info("done %s", remote)
    return "uploaded"


def main(argv: list[str] | None = None, client: WorkspaceClient | None = None) -> dict[str, str]:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--all", action="store_true", help="upload every downloaded month")
    group.add_argument("--months", nargs="+", help="months to upload, as YYYY-MM")
    parser.add_argument("--src", type=Path, default=default_raw_dir(), help="local archive folder")
    parser.add_argument(
        "--volume",
        default=os.getenv("UC_VOLUME_PATH", DEFAULT_VOLUME),
        help="volume root (default: UC_VOLUME_PATH or %(default)s)",
    )
    parser.add_argument("--force", action="store_true", help="upload even if the remote file matches")
    parser.add_argument("--dry-run", action="store_true", help="show what would be uploaded")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    available = local_months(args.src)
    if args.all:
        wanted = sorted(available)
    else:
        missing = sorted(set(args.months) - set(available))
        if missing:
            parser.error(f"not downloaded yet: {', '.join(missing)} (run ingestion.download_archive)")
        wanted = sorted(args.months)

    if not wanted:
        parser.error(f"no data-YYYY-MM.parquet files in {args.src}")

    client = client or WorkspaceClient()
    remote_dir = f"{args.volume.rstrip('/')}/archive"
    results = {
        m: upload_file(client, available[m], remote_dir, force=args.force, dry_run=args.dry_run)
        for m in wanted
    }
    log.info("summary: %s", ", ".join(f"{m}={r}" for m, r in results.items()))
    return results


if __name__ == "__main__":
    main()
