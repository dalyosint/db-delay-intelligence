"""Build dbt/seeds/station_coordinates.csv: latitude/longitude for German stations, by EVA number.

The train archive has no coordinates. Wikidata (CC0) stores the EVA/IBNR number of stations
(property P954) and their coordinates (P625). We keep German stations (EVA 80xxxxx) and write
the EVA in the archive's format: 8 characters with a leading zero (8000207 -> 08000207).

    python -m ingestion.station_coordinates
"""

from __future__ import annotations

import argparse
import csv
import io
import logging
import re
from pathlib import Path

import requests

SPARQL_URL = "https://query.wikidata.org/sparql"
QUERY = """
SELECT ?eva ?lat ?lon WHERE {
  ?s wdt:P954 ?eva ;
     p:P625/psv:P625 [ wikibase:geoLatitude ?lat ; wikibase:geoLongitude ?lon ] .
}
"""
GERMAN_EVA = re.compile(r"^0?80\d{5}$")
DEFAULT_OUT = Path("dbt/seeds/station_coordinates.csv")
USER_AGENT = "db-delay-intelligence/0.1 (open data project)"

log = logging.getLogger("station_coordinates")


def normalize_eva(raw: str) -> str | None:
    """'8000207' or '08000207' -> '08000207'; anything that isn't a German EVA -> None."""
    raw = raw.strip()
    return raw.zfill(8) if GERMAN_EVA.match(raw) else None


def parse_rows(csv_text: str) -> list[tuple[str, float, float]]:
    """Wikidata CSV -> sorted (eva, lat, lon), one row per EVA (first coordinate wins)."""
    seen: dict[str, tuple[float, float]] = {}
    for row in csv.DictReader(io.StringIO(csv_text)):
        eva = normalize_eva(row["eva"])
        if eva and eva not in seen:
            seen[eva] = (round(float(row["lat"]), 5), round(float(row["lon"]), 5))
    return [(eva, lat, lon) for eva, (lat, lon) in sorted(seen.items())]


def fetch_csv(session: requests.Session | None = None) -> str:
    http = session or requests.Session()
    resp = http.get(
        SPARQL_URL,
        params={"query": QUERY},
        headers={"Accept": "text/csv", "User-Agent": USER_AGENT},
        timeout=120,
    )
    resp.raise_for_status()
    return resp.text


def write_seed(rows: list[tuple[str, float, float]], out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["eva", "lat", "lon"])
        writer.writerows(rows)


def main(argv: list[str] | None = None, session: requests.Session | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    rows = parse_rows(fetch_csv(session))
    if not rows:
        raise RuntimeError("Wikidata returned no German stations")
    write_seed(rows, args.out)
    log.info("wrote %d stations to %s", len(rows), args.out)
    return len(rows)


if __name__ == "__main__":
    main()
