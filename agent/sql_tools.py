"""Safe, read-only SQL over the gold tables: the only way the agent touches data.

check_sql() is the guard. It accepts one SELECT over the allowed gold tables, qualifies the
table names, and caps the row count. run_sql() executes on the Databricks SQL warehouse.
"""

from __future__ import annotations

import os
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
