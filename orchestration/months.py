"""Which archive month a pipeline run should process. No third-party imports: Airflow loads this."""

from __future__ import annotations

import re
from datetime import date, datetime

MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def previous_month(day: date | datetime) -> str:
    """'YYYY-MM' of the month before `day` (a run on 2027-01-03 processes 2026-12)."""
    year, month = (day.year, day.month - 1) if day.month > 1 else (day.year - 1, 12)
    return f"{year:04d}-{month:02d}"


def resolve_month(requested: str | None, run_day: date | datetime) -> str:
    """The month asked for (manual run), else the month before the run (scheduled run)."""
    if requested:
        requested = requested.strip()
        if not MONTH_RE.match(requested):
            raise ValueError(f"month must look like YYYY-MM, got {requested!r}")
        return requested
    return previous_month(run_day)
