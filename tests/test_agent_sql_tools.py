from pathlib import Path
from types import SimpleNamespace

import pytest

from agent.schema import TABLES, schema_prompt
from agent.sql_tools import (
    MAX_ROWS,
    QueryResult,
    UnsafeSQL,
    check_sql,
    find_station_sql,
    fold_name,
    run_sql,
    station_summary,
    station_summary_sql,
)

GOLD_MODELS = Path(__file__).resolve().parents[1] / "dbt" / "models" / "gold"


def test_every_agent_table_is_a_gold_model():
    for name in TABLES:
        assert (GOLD_MODELS / f"{name}.sql").exists(), name


def test_schema_prompt_lists_tables_and_metrics():
    text = schema_prompt()
    assert all(name in text for name in TABLES)
    assert "on_time_rate" in text


def test_qualifies_tables_and_adds_limit():
    out = check_sql("select station_name from dim_station")
    assert "workspace.db_gold.dim_station" in out
    assert out.endswith(f"LIMIT {MAX_ROWS}")


def test_keeps_small_limit_and_caps_big_one():
    assert check_sql("select * from dim_station limit 5").endswith("LIMIT 5")
    assert check_sql("select * from dim_station limit 100000").endswith(f"LIMIT {MAX_ROWS}")


def test_join_cte_and_union_are_allowed():
    sql = """
        with d as (select eva, avg(on_time_rate) r from db_gold.fct_station_daily group by eva)
        select s.station_name, d.r from d join workspace.db_gold.dim_station s using (eva)
        order by d.r limit 10
    """
    out = check_sql(sql)
    assert "workspace.db_gold.fct_station_daily" in out
    assert "FROM d JOIN" in out
    check_sql("select weather_class from mart_delay_by_weather union all select 'x'")


@pytest.mark.parametrize(
    "sql",
    [
        "drop table dim_station",
        "delete from dim_station",
        "insert into dim_station select * from dim_station",
        "update dim_station set station_name = 'x'",
        "create table x as select 1",
        "select 1; select 2",
        "show tables",
        "select * from silver_stops",
        "select * from workspace.db_silver.silver_stops",
        "select * from db_bronze.dim_station",
        "select * from other.db_gold.dim_station",
        "select * from read_files('/Volumes/workspace/db_bronze/raw')",
        "select * from range(10)",
        "select http_request('https://example.com')",
        "select ai_query('m', 'hi')",
        "select secret('scope', 'key')",
        "select * from dim_station where eva in (select eva from db_silver.silver_stops)",
        "",
        "select from where",
    ],
)
def test_refuses_unsafe_or_out_of_scope(sql):
    with pytest.raises(UnsafeSQL):
        check_sql(sql)


def _fake_client(state="SUCCEEDED", rows=None, error=None):
    calls = []

    def execute_statement(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(
            status=SimpleNamespace(
                state=SimpleNamespace(value=state),
                error=SimpleNamespace(message=error) if error else None,
            ),
            manifest=SimpleNamespace(
                schema=SimpleNamespace(columns=[SimpleNamespace(name="eva"), SimpleNamespace(name="n")]),
                truncated=False,
            ),
            result=SimpleNamespace(data_array=rows),
        )

    return SimpleNamespace(statement_execution=SimpleNamespace(execute_statement=execute_statement)), calls


def test_run_sql_sends_checked_sql():
    client, calls = _fake_client(rows=[["08000207", "3"]])
    res = run_sql("select eva, n_stops n from dim_station", client=client, warehouse_id="wh")
    assert res.error is None and res.columns == ["eva", "n"] and res.rows == [["08000207", "3"]]
    assert "workspace.db_gold.dim_station" in calls[0]["statement"]
    assert calls[0]["warehouse_id"] == "wh"


def test_run_sql_refusal_never_reaches_warehouse():
    client, calls = _fake_client()
    res = run_sql("drop table dim_station", client=client, warehouse_id="wh")
    assert res.error and not calls


def test_run_sql_reports_sql_errors():
    client, _ = _fake_client(state="FAILED", error="UNRESOLVED_COLUMN foo")
    res = run_sql("select foo from dim_station", client=client, warehouse_id="wh")
    assert "UNRESOLVED_COLUMN" in res.error


def test_to_text():
    res = QueryResult(sql="", columns=["a", "b"], rows=[[1, None], [2, "x"]])
    assert res.to_text() == "| a | b |\n|---|---|\n| 1 |  |\n| 2 | x |"
    assert QueryResult(sql="", columns=[], rows=[]).to_text() == "(no rows)"
    assert QueryResult(sql="", columns=[], rows=[], error="boom").to_text() == "ERROR: boom"
    many = QueryResult(sql="", columns=["a"], rows=[[i] for i in range(40)])
    assert many.to_text().endswith("(40 rows, 30 shown)")


def test_fold_name_spellings_match():
    assert (
        fold_name("München Hbf")
        == fold_name("Muenchen hbf")
        == fold_name("munchen HBF")
        == ["munchen", "hbf"]
    )
    assert fold_name("Köln/Bonn") == ["koln", "bonn"]
    assert fold_name("Frankfurt (Main) Hbf") == ["frankfurt", "main", "hbf"]


def test_find_station_sql_is_safe_and_checked():
    sql = find_station_sql("Köln Hbf'; drop table x --")
    assert "drop" in sql and ";" not in sql and "--" not in sql  # only [a-z0-9] words get in
    assert "workspace.db_gold.dim_station" in check_sql(sql)
    assert find_station_sql("  !!  ") is None


def test_station_summary_sql_is_checked_and_weighted():
    sql = station_summary_sql("München Hbf", "2026-11-01", "2026-11-30")
    out = check_sql(sql)
    assert "workspace.db_gold.fct_station_daily" in out and "workspace.db_gold.dim_station" in out
    assert "service_date >= '2026-11-01'" in sql and "service_date <= '2026-11-30'" in sql
    assert "avg(" not in sql.lower()


def test_station_summary_ignores_bad_dates():
    sql = station_summary_sql("Köln", "2026-11-01'; drop table x", "yesterday")
    assert "drop" not in sql and "yesterday" not in sql and "service_date >=" not in sql


def test_station_summary_reports_no_match():
    def empty(sql):
        return QueryResult(sql=sql, columns=["station_name"], rows=[[None]])

    assert "no station matches" in station_summary("Nowhere", run_query=empty).error
    assert station_summary("!!").error == "give a station name"
