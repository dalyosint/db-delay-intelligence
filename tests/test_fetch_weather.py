from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

from ingestion import fetch_weather as fw
from ingestion.fetch_weather import Station, group_by_square, main, month_window, with_coordinates


def hourly(start_utc: datetime, hours: int) -> list[dict]:
    return [
        {
            "timestamp": (start_utc + timedelta(hours=h)).isoformat(),
            "temperature": 5.0,
            "precipitation": 0.5 if h % 2 else 0.0,
            "wind_speed": 10,
            "wind_gust_speed": None,
            "cloud_cover": 100,
            "relative_humidity": 90,
            "visibility": 10000,
            "sunshine": 0,
            "condition": "rain",
            "icon": "rain",
            "source_id": 42,
        }
        for h in range(hours)
    ]


class FakeHttp:
    """Bright Sky stand-in: returns every hour of the asked window, last_date included."""

    def __init__(self):
        self.calls = []

    def get(self, url, params, headers, timeout):
        self.calls.append(params)
        start = datetime.fromisoformat(params["date"]).astimezone(UTC)
        end = datetime.fromisoformat(params["last_date"]).astimezone(UTC)
        body = {"weather": hourly(start, int((end - start).total_seconds() // 3600) + 1)}
        return SimpleNamespace(status_code=200, raise_for_status=lambda: None, json=lambda: body)


def test_month_window_is_local_time_and_handles_dst():
    start, end = month_window("2026-10")  # DST ends on 2026-10-25: 745 hours
    assert start.astimezone(UTC) == datetime(2026, 9, 30, 22, tzinfo=UTC)
    assert end.astimezone(UTC) == datetime(2026, 10, 31, 23, tzinfo=UTC)
    assert end.astimezone(UTC) - start.astimezone(UTC) == timedelta(hours=745)
    assert month_window("2026-12")[1] == datetime(2027, 1, 1, tzinfo=fw.BERLIN)
    with pytest.raises(ValueError):
        month_window("2026-13")


def test_stations_without_coordinates_are_skipped():
    coords = {"08000207": (50.94, 6.96)}
    assert with_coordinates(["08000207", "08000999"], coords) == [Station("08000207", 50.94, 6.96)]


def test_nearby_stations_share_a_square_keyed_by_busiest():
    hbf = Station("08000207", 50.943, 6.959)
    deutz = Station("08003368", 50.941, 6.975)
    bonn = Station("08000044", 50.732, 7.097)
    squares = group_by_square([hbf, deutz, bonn])
    assert squares == {hbf: ["08000207", "08003368"], bonn: ["08000044"]}


def fake_client(evas):
    result = SimpleNamespace(data_array=[[e] for e in evas])
    status = SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"))
    return SimpleNamespace(
        statement_execution=SimpleNamespace(
            execute_statement=lambda **kw: SimpleNamespace(status=status, result=result)
        )
    )


def test_fetch_month_end_to_end(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABRICKS_WAREHOUSE_ID", "wh")
    monkeypatch.setattr(fw.time, "sleep", lambda s: None)
    seed = tmp_path / "seed.csv"
    seed.write_text("eva,lat,lon\n08000207,50.943,6.959\n08003368,50.941,6.975\n08000044,50.732,7.097\n")
    http = FakeHttp()

    args = ["--months", "2026-11", "--seed", str(seed), "--out", str(tmp_path), "--no-upload"]
    assert main(args, client=fake_client(["08000207", "08003368", "08000044"]), http=http) == {
        "2026-11": "fetched"
    }

    assert len(http.calls) == 2  # Köln Hbf + Deutz share one call
    table = pq.read_table(tmp_path / "weather-2026-11.parquet")
    assert table.num_rows == 3 * 720  # 3 stations x 720 hours, last_date hour dropped
    ts = table.column("timestamp_utc").to_pylist()
    assert min(ts) == datetime(2026, 10, 31, 23, tzinfo=UTC)
    assert max(ts) == datetime(2026, 11, 30, 22, tzinfo=UTC)
    assert table.column("wind_gust_speed").null_count == table.num_rows

    # second run: file exists, nothing fetched again
    main(args, client=fake_client([]), http=http)
    assert len(http.calls) == 2


def test_retry_then_give_up_on_server_errors(monkeypatch):
    monkeypatch.setattr(fw.time, "sleep", lambda s: None)

    class Down:
        calls = 0

        def get(self, *a, **kw):
            Down.calls += 1
            return SimpleNamespace(status_code=503, raise_for_status=lambda: None)

    start, end = month_window("2026-11")
    with pytest.raises(fw.requests.HTTPError):
        fw.fetch_square(Down(), 50.9, 6.9, start, end)
    assert Down.calls == 3


def test_bad_month_rejected():
    with pytest.raises(SystemExit):
        main(["--months", "nov"], client=fake_client([]))
