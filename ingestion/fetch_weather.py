"""Fetch hourly weather (Bright Sky / DWD) for the busiest stations and upload it to the volume.

    python -m ingestion.fetch_weather --months 2026-11            # top 200 stations, then upload
    python -m ingestion.fetch_weather --months 2026-11 --no-upload

1. The top N stations by stops come from gold (workspace.db_gold.dim_station).
2. Their coordinates come from dbt/seeds/station_coordinates.csv.
3. Stations in the same ~10 km square share one Bright Sky call (same weather).
4. One call per square covers the whole month (local German time).
5. Output: data/raw/weather/weather-YYYY-MM.parquet, one row per station and hour,
   uploaded to <volume>/weather/. A month is re-fetched only with --force.
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from dotenv import load_dotenv

from ingestion.download_archive import is_valid_parquet
from ingestion.upload_to_volume import upload_file
from orchestration.months import MONTH_RE

BRIGHT_SKY_URL = "https://api.brightsky.dev/weather"
BERLIN = ZoneInfo("Europe/Berlin")
DEFAULT_SEED = Path("dbt/seeds/station_coordinates.csv")
DEFAULT_VOLUME = "/Volumes/workspace/db_bronze/raw"
DIM_STATION = "workspace.db_gold.dim_station"
USER_AGENT = "db-delay-intelligence/0.1 (open data project)"

# Weather fields kept from Bright Sky (DWD units: degC, mm, km/h, %, m, min).
NUMERIC_FIELDS = [
    "temperature",
    "precipitation",
    "wind_speed",
    "wind_gust_speed",
    "cloud_cover",
    "relative_humidity",
    "visibility",
    "sunshine",
]
SCHEMA = pa.schema(
    [
        ("eva", pa.string()),
        ("weather_lat", pa.float64()),
        ("weather_lon", pa.float64()),
        ("timestamp_utc", pa.timestamp("us", tz="UTC")),
        *[(f, pa.float64()) for f in NUMERIC_FIELDS],
        ("condition", pa.string()),
        ("icon", pa.string()),
        ("source_id", pa.int64()),
        ("month", pa.string()),
    ]
)

log = logging.getLogger("fetch_weather")


@dataclass(frozen=True)
class Station:
    eva: str
    lat: float
    lon: float


def default_weather_dir() -> Path:
    return Path(os.getenv("DATA_DIR", "data")) / "raw" / "weather"


def load_coordinates(seed: Path) -> dict[str, tuple[float, float]]:
    with seed.open() as f:
        return {r["eva"]: (float(r["lat"]), float(r["lon"])) for r in csv.DictReader(f)}


def with_coordinates(evas: list[str], coords: dict[str, tuple[float, float]]) -> list[Station]:
    """Stations (in the given order) that have coordinates; the rest are logged and skipped."""
    missing = [e for e in evas if e not in coords]
    if missing:
        log.warning("no coordinates for %d stations, skipped: %s", len(missing), ", ".join(missing))
    return [Station(e, *coords[e]) for e in evas if e in coords]


def group_by_square(stations: list[Station], precision: int = 1) -> dict[Station, list[str]]:
    """Group stations into ~10 km squares. Key = the first (busiest) station of the square,
    whose coordinates are used for the weather call; value = every EVA in that square."""
    squares: dict[tuple[float, float], list[Station]] = defaultdict(list)
    for s in stations:
        squares[(round(s.lat, precision), round(s.lon, precision))].append(s)
    return {members[0]: [m.eva for m in members] for members in squares.values()}


def month_window(month: str) -> tuple[datetime, datetime]:
    """[start, end) of a month in German local time, as aware datetimes (handles DST)."""
    if not MONTH_RE.match(month):
        raise ValueError(f"month must look like YYYY-MM, got {month!r}")
    year, mon = int(month[:4]), int(month[5:])
    start = datetime(year, mon, 1, tzinfo=BERLIN)
    end = datetime(year + (mon == 12), mon % 12 + 1, 1, tzinfo=BERLIN)
    return start, end


def fetch_square(
    http: requests.Session, lat: float, lon: float, start: datetime, end: datetime, retries: int = 3
) -> list[dict]:
    """Hourly records for one location, start <= timestamp < end."""
    params = {"lat": lat, "lon": lon, "date": start.isoformat(), "last_date": end.isoformat()}
    for attempt in range(1, retries + 1):
        try:
            resp = http.get(BRIGHT_SKY_URL, params=params, headers={"User-Agent": USER_AGENT}, timeout=60)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            break
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as err:
            response = err.response if isinstance(err, requests.HTTPError) else None
            status = getattr(response, "status_code", None)
            if attempt == retries or (status is not None and status < 500 and status != 429):
                raise
            log.warning("weather call failed (%s), retry %d/%d", err, attempt, retries - 1)
            time.sleep(2**attempt)
    start_utc, end_utc = start.astimezone(UTC), end.astimezone(UTC)
    rows = []
    for rec in resp.json().get("weather", []):
        ts = datetime.fromisoformat(rec["timestamp"]).astimezone(UTC)
        if start_utc <= ts < end_utc:
            rows.append({**rec, "timestamp_utc": ts})
    return rows


def build_rows(month: str, square_key: Station, evas: list[str], records: list[dict]) -> list[dict]:
    """One output row per station of the square and per hour."""
    rows = []
    for rec in records:
        base = {
            "weather_lat": square_key.lat,
            "weather_lon": square_key.lon,
            "timestamp_utc": rec["timestamp_utc"],
            **{f: (float(rec[f]) if rec.get(f) is not None else None) for f in NUMERIC_FIELDS},
            "condition": rec.get("condition"),
            "icon": rec.get("icon"),
            "source_id": rec.get("source_id"),
            "month": month,
        }
        rows.extend({"eva": eva, **base} for eva in evas)
    return rows


def write_parquet(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp, compression="zstd")
    tmp.replace(path)


def fetch_month(month: str, stations: list[Station], out_dir: Path, http=None, pause: float = 0.2) -> Path:
    http = http or requests.Session()
    start, end = month_window(month)
    squares = group_by_square(stations)
    log.info("%s: %d stations in %d weather squares", month, len(stations), len(squares))
    rows: list[dict] = []
    for i, (key, evas) in enumerate(squares.items(), 1):
        records = fetch_square(http, key.lat, key.lon, start, end)
        if not records:
            raise RuntimeError(f"no weather for square at {key.lat},{key.lon} ({month})")
        rows.extend(build_rows(month, key, evas, records))
        if i % 10 == 0:
            log.info("  %d/%d squares", i, len(squares))
        time.sleep(pause)
    path = out_dir / f"weather-{month}.parquet"
    write_parquet(rows, path)
    log.info("wrote %s (%d rows)", path, len(rows))
    return path


def top_station_evas(client, warehouse_id: str, top: int) -> list[str]:
    """EVA numbers of the `top` stations with the most stops, from gold."""
    resp = client.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=f"SELECT eva FROM {DIM_STATION} ORDER BY n_stops DESC, eva LIMIT {int(top)}",
        wait_timeout="50s",
    )
    state = resp.status.state.value if resp.status and resp.status.state else "UNKNOWN"
    if state != "SUCCEEDED":
        raise RuntimeError(f"top stations query ended with {state}")
    return [r[0] for r in (resp.result.data_array or [])]


def main(argv: list[str] | None = None, client=None, http=None) -> dict[str, str]:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--months", nargs="+", required=True, help="months as YYYY-MM")
    parser.add_argument("--top", type=int, default=200, help="number of busiest stations (default 200)")
    parser.add_argument("--seed", type=Path, default=DEFAULT_SEED, help="station coordinates CSV")
    parser.add_argument("--out", type=Path, default=default_weather_dir())
    parser.add_argument("--volume", default=os.getenv("UC_VOLUME_PATH", DEFAULT_VOLUME))
    parser.add_argument("--force", action="store_true", help="fetch again even if the file exists")
    parser.add_argument("--no-upload", action="store_true", help="only write the local file")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    bad = [m for m in args.months if not MONTH_RE.match(m)]
    if bad:
        parser.error(f"months must look like YYYY-MM: {', '.join(bad)}")

    if client is None:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()

    stations: list[Station] | None = None
    results = {}
    for month in sorted(set(args.months)):
        path = args.out / f"weather-{month}.parquet"
        if is_valid_parquet(path) and not args.force:
            log.info("skip fetch %s (already at %s)", month, path)
        else:
            if stations is None:
                warehouse = os.environ.get("DATABRICKS_WAREHOUSE_ID")
                if not warehouse:
                    parser.error("DATABRICKS_WAREHOUSE_ID is not set (see .env.example)")
                evas = top_station_evas(client, warehouse, args.top)
                stations = with_coordinates(evas, load_coordinates(args.seed))
            fetch_month(month, stations, args.out, http=http)
        if args.no_upload:
            results[month] = "fetched"
            continue

        results[month] = upload_file(client, path, f"{args.volume.rstrip('/')}/weather", force=args.force)
    log.info("summary: %s", ", ".join(f"{m}={r}" for m, r in results.items()))
    return results


if __name__ == "__main__":
    main()
