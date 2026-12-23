"""Safe, read-only SQL over the gold tables: the only way the agent touches data.

check_sql() is the guard. It accepts one SELECT over the allowed gold tables, qualifies the
table names, and caps the row count. run_sql() executes on the Databricks SQL warehouse.
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp

from agent.schema import CATALOG, SCHEMA, TABLES

MAX_ROWS = 200
DIALECT = "databricks"

# Functions that reach outside the gold tables or call models/services.
BLOCKED_FUNCTIONS = {
    "read_files",
    "http_request",
    "remote_query",
    "ai_query",
    "ai_gen",
    "java_method",
    "reflect",
    "secret",
    "try_secret",
}
BLOCKED_NODES = (exp.DML, exp.DDL, exp.Command, exp.Set, exp.Use, exp.Transaction)


class UnsafeSQL(ValueError):
    """The query was refused; the message is safe to show to the model so it can retry."""


def check_sql(sql: str, max_rows: int = MAX_ROWS) -> str:
    """Return a safe, fully-qualified version of `sql`, or raise UnsafeSQL."""
    try:
        statements = [s for s in sqlglot.parse(sql, read=DIALECT) if s is not None]
    except sqlglot.errors.ParseError as e:
        raise UnsafeSQL(f"could not parse SQL: {e}") from e
    if len(statements) != 1:
        raise UnsafeSQL("send exactly one SQL statement")
    tree = statements[0]
    if not isinstance(tree, exp.Query) or tree.find(*BLOCKED_NODES):
        raise UnsafeSQL("only SELECT queries are allowed")

    for fn in tree.find_all(exp.Func):
        name = (fn.name if isinstance(fn, exp.Anonymous) else fn.sql_name()).lower()
        if name in BLOCKED_FUNCTIONS:
            raise UnsafeSQL(f"function {name} is not allowed")

    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    for table in tree.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier):
            raise UnsafeSQL("table functions are not allowed; query the gold tables by name")
        name, db, catalog = table.name.lower(), table.db.lower(), table.catalog.lower()
        if not db and not catalog and name in ctes:
            continue
        if name not in TABLES or (db and db != SCHEMA) or (catalog and catalog != CATALOG):
            allowed = ", ".join(TABLES)
            raise UnsafeSQL(f"table {table.sql(dialect=DIALECT)} is not allowed; use one of: {allowed}")
        table.set("db", exp.to_identifier(SCHEMA))
        table.set("catalog", exp.to_identifier(CATALOG))

    limit = tree.args.get("limit")
    current = None
    if limit is not None:
        value = limit.expression
        current = int(value.name) if isinstance(value, exp.Literal) and value.is_int else None
    if current is None or current > max_rows:
        tree = tree.limit(max_rows, copy=False)
    return tree.sql(dialect=DIALECT)


# Per-row ratios: averaging them weights a quiet station-day like a busy one.
RATE_COLUMNS = {"on_time_rate", "canceled_rate", "avg_delay_min", "p90_delay_min"}
WEIGHTED_HINT = (
    "do not avg() {col}: weight it, e.g. sum(on_time_rate * n_measured) / sum(n_measured), "
    "sum(avg_delay_min * n_measured) / sum(n_measured), sum(n_canceled) / sum(n_stops)"
)


def lint_sql(sql: str) -> str | None:
    """Analysis mistakes the guard allows but that give wrong numbers. None = looks fine."""
    try:
        tree = sqlglot.parse_one(sql, read=DIALECT)
    except sqlglot.errors.ParseError:
        return None  # check_sql reports parse errors
    for avg in tree.find_all(exp.Avg):
        for col in avg.find_all(exp.Column):
            if col.name.lower() in RATE_COLUMNS:
                return WEIGHTED_HINT.format(col=col.name)
    return None


@dataclass
class QueryResult:
    sql: str
    columns: list[str]
    rows: list[list]
    truncated: bool = False
    error: str | None = None
    notes: list[str] = field(default_factory=list)

    def to_text(self, max_rows: int = 30) -> str:
        """A compact markdown table for the model (and for humans)."""
        if self.error:
            return f"ERROR: {self.error}"
        if not self.rows:
            return "(no rows)"
        shown = self.rows[:max_rows]
        out = ["| " + " | ".join(self.columns) + " |", "|" + "---|" * len(self.columns)]
        out += ["| " + " | ".join("" if v is None else str(v) for v in r) + " |" for r in shown]
        if len(self.rows) > len(shown) or self.truncated:
            out.append(f"({len(self.rows)} rows{' or more' if self.truncated else ''}, {len(shown)} shown)")
        return "\n".join(out)


def run_sql(sql: str, client=None, warehouse_id: str | None = None) -> QueryResult:
    """Check and run `sql` on the warehouse. Refusals and SQL errors come back in .error."""
    try:
        safe = check_sql(sql)
    except UnsafeSQL as e:
        return QueryResult(sql=sql, columns=[], rows=[], error=str(e))

    warehouse_id = warehouse_id or os.environ.get("DATABRICKS_WAREHOUSE_ID")
    if not warehouse_id:
        raise RuntimeError("DATABRICKS_WAREHOUSE_ID is not set")
    from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout

    if client is None:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()

    resp = client.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=safe,
        catalog=CATALOG,
        schema=SCHEMA,
        wait_timeout="50s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL,
    )
    state = resp.status.state.value if resp.status and resp.status.state else "UNKNOWN"
    if state != "SUCCEEDED":
        err = resp.status.error.message if resp.status and resp.status.error else state
        return QueryResult(sql=safe, columns=[], rows=[], error=err)

    columns = [c.name for c in resp.manifest.schema.columns] if resp.manifest else []
    rows = (resp.result.data_array if resp.result else None) or []
    truncated = bool(resp.manifest and resp.manifest.truncated)
    return QueryResult(sql=safe, columns=columns, rows=rows, truncated=truncated)


# Spelling-tolerant station search: Köln = Koeln = Koln, München = Muenchen = Munchen.
_FOLD = [("ä", "a"), ("ö", "o"), ("ü", "u"), ("ae", "a"), ("oe", "o"), ("ue", "u"), ("ß", "ss")]


def fold_name(text: str) -> list[str]:
    """Lower-case words with umlaut spellings folded the same way the SQL side folds them."""
    text = text.lower()
    for a, b in _FOLD:
        text = text.replace(a, b)
    return re.findall(r"[a-z0-9]+", text)


def _fold_sql(col: str) -> str:
    expr = f"lower({col})"
    for a, b in _FOLD:
        expr = f"replace({expr}, '{a}', '{b}')"
    return f"regexp_replace({expr}, '[^a-z0-9]+', ' ')"


def find_station_sql(name: str, limit: int = 10) -> str | None:
    words = fold_name(name)[:6]
    if not words:
        return None
    where = " and ".join(f"{_fold_sql('station_name')} like '%{w}%'" for w in words)
    return (
        f"select eva, station_name, n_stops from dim_station where {where} "
        f"order by n_stops desc limit {int(limit)}"
    )


def find_station(name: str, run_query: Callable[[str], QueryResult] = run_sql) -> QueryResult:
    """Stations whose name contains every word of `name`, busiest first."""
    sql = find_station_sql(name)
    if sql is None:
        return QueryResult(sql="", columns=[], rows=[], error="give a station name")
    return run_query(sql)


_ISO_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def station_summary_sql(name: str, start_date: str = "", end_date: str = "") -> str | None:
    """Weighted figures for the busiest station matching `name` (all its eva ids), in one row."""
    words = fold_name(name)[:6]
    if not words:
        return None
    match = " and ".join(f"{_fold_sql('station_name')} like '%{w}%'" for w in words)
    period = "".join(
        f" and service_date {op} '{day}'"
        for op, day in ((">=", start_date), ("<=", end_date))
        if day and _ISO_DAY.match(day)
    )
    return f"""with m as (select eva, station_name, n_stops from dim_station where {match}),
pick as (select station_name from m order by n_stops desc limit 1),
e as (select eva from m where station_name = (select station_name from pick)),
days as (
  select service_date, sum(n_stops) as n, sum(n_canceled) as c, sum(n_measured) as nm,
    sum(on_time_rate * n_measured) / sum(n_measured) as r,
    sum(avg_delay_min * n_measured) / sum(n_measured) as dly
  from fct_station_daily where eva in (select eva from e){period} group by service_date)
select (select station_name from pick) as station_name,
  (select array_join(collect_list(eva), ', ') from e) as eva_ids,
  min(service_date) as first_day, max(service_date) as last_day, sum(n) as stops,
  round(sum(r * nm) / sum(nm) * 100, 1) as on_time_pct,
  round(sum(dly * nm) / sum(nm), 1) as avg_delay_min,
  round(sum(c) / sum(n) * 100, 1) as canceled_pct,
  min_by(service_date, r) as worst_day, round(min(r) * 100, 1) as worst_day_on_time_pct,
  max_by(service_date, r) as best_day, round(max(r) * 100, 1) as best_day_on_time_pct,
  (select array_join(slice(collect_set(station_name), 1, 6), ' | ') from m) as other_matches
from days"""


def station_summary(
    name: str, start_date: str = "", end_date: str = "", run_query: Callable[[str], QueryResult] = run_sql
) -> QueryResult:
    sql = station_summary_sql(name, start_date, end_date)
    if sql is None:
        return QueryResult(sql="", columns=[], rows=[], error="give a station name")
    res = run_query(sql)
    if not res.error and (not res.rows or res.rows[0][0] is None):
        return QueryResult(sql=res.sql, columns=[], rows=[], error=f"no station matches {name!r}")
    return res
