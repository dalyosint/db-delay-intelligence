import pytest

from agent.grounding import ungrounded
from agent.sql_tools import lint_sql

RESULT = "| weather_class | on_time_pct | avg_delay | rate |\n| heavy_rain | 66.7 | 6.24 | 0.8352 |"


@pytest.mark.parametrize(
    "answer",
    [
        "66.7% on time, 6.2 min",  # rounded to the answer's precision
        "66,7 % pünktlich, 6,24 Minuten",  # German decimal comma
        "overall 83.5% (0.8352)",  # rate x 100
        "within 5 minutes, 90th percentile, 100% sure",  # ignored small/standard numbers
        "Hello! No numbers here.",
        "From 2026-11-01 on, 12345 stops",  # date and number from the note/question
        "Im November 2026, am 1. November",  # parts of a known date
    ],
)
def test_grounded(answer):
    assert ungrounded(answer, [RESULT, "Data from 2026-11-01, 12345 stops"]) == []


def test_invented_numbers_and_dates_are_caught():
    assert ungrounded("66.8% on time, 18.5 min on 2026-11-30", [RESULT]) == ["2026-11-30", "66.8", "18.5"]


@pytest.mark.parametrize(
    "sql",
    [
        "select avg(on_time_rate) from fct_station_daily",
        "select round(avg(d.avg_delay_min), 1) from fct_station_daily d",
        "select avg(canceled_rate * 100) from fct_train_type_daily",
    ],
)
def test_lint_rejects_averaged_rates(sql):
    assert "n_measured" in lint_sql(sql)


def test_lint_accepts_weighted_and_plain_sql():
    assert lint_sql("select sum(on_time_rate * n_measured) / sum(n_measured) from fct_station_daily") is None
    assert lint_sql("select avg(n_stops) from fct_station_daily") is None
    assert lint_sql("select from where") is None
