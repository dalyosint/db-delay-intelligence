from datetime import date, datetime

import pytest

from orchestration.months import previous_month, resolve_month


@pytest.mark.parametrize(
    ("day", "expected"),
    [(date(2027, 1, 3), "2026-12"), (date(2026, 12, 3), "2026-11"), (datetime(2026, 3, 31, 23), "2026-02")],
)
def test_previous_month(day, expected):
    assert previous_month(day) == expected


def test_scheduled_run_takes_previous_month():
    assert resolve_month("", date(2027, 1, 3)) == "2026-12"
    assert resolve_month(None, date(2027, 1, 3)) == "2026-12"


def test_manual_month_wins():
    assert resolve_month(" 2026-11 ", date(2027, 1, 3)) == "2026-11"


@pytest.mark.parametrize("bad", ["2026-13", "2026-1", "nov", "2026/11"])
def test_bad_month_rejected(bad):
    with pytest.raises(ValueError):
        resolve_month(bad, date(2027, 1, 3))
