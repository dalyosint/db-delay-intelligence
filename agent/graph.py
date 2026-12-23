"""The Ask agent: a question in, SQL over gold, an answer out.

    START -> model --(tool call)--> tools -> model ...
                 |--(answer)---------------------> check --(numbers grounded)--> END
                 \\--(budget spent)--> final ----^     \\--(invented numbers, once)--> model

The model only reaches data through the run_sql tool, which goes through check_sql().
Every query it ran is kept in state["queries"] so a UI can show its work.
"""

from __future__ import annotations

import operator
import re
from collections.abc import Callable
from typing import Annotated, TypedDict

from langchain_core.messages import AIMessage, AnyMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.graph import END, START, StateGraph, add_messages

from agent.grounding import ungrounded
from agent.schema import schema_prompt
from agent.sql_tools import QueryResult, find_station, lint_sql, run_sql, station_summary

MAX_TOOL_CALLS = 5
SHOWN_ROWS = 30
MANY_ROWS_HINT = (
    "Only part of the rows is shown. Never average or total rows yourself: for an overall figure, "
    "run a query that aggregates in SQL and returns one row."
)

SYSTEM_PROMPT = f"""You are the data analyst of "DB Delay Intelligence", which tracks Deutsche Bahn
train delays. Tools:
- station_summary(name, start_date, end_date): how one station did (on-time %, delay,
  cancellations, worst and best day). Use it for any question about a single named station.
- run_sql(query): any other question, one SELECT over the gold tables.
- find_station(name): a station's eva id(s), to filter run_sql on a station.

{schema_prompt()}

Rules:
- Always get numbers from a tool before you state them. Never invent or compute numbers.
- One Databricks SQL SELECT per call. Aggregate in SQL; return few rows; round values.
- Use one table. Join only dim_station (on eva) when you need station names.
- Rates are 0..1: multiply by 100 for percentages.
- Never avg() a rate or a delay across rows; weight by n_measured / n_stops as in the examples.
- Weather: filter on weather_class, never weather_condition (raw text). For weather in general,
  read mart_delay_by_weather (already weighted).
- For a named station, call find_station first, then filter run_sql on its eva values.
  Never match station names with like yourself. A name can have several eva ids: use all rows
  with that exact name, eva in ('...', '...').
- To judge "is X worse", return X and a baseline (overall, or dry weather) in the same query.
- If a query fails, read the error, fix the SQL and try again.
- Answer briefly in the language of the question, with the key numbers, and say which dates
  and stations the answer covers.

Examples of good queries:
-- Does heavy rain make trains late?
select weather_class, round(on_time_rate * 100, 1) as on_time_pct, round(avg_delay_min, 1) as avg_delay
from mart_delay_by_weather where weather_class in ('heavy_rain', 'dry')
-- Least punctual big stations
select s.station_name, sum(d.n_stops) as stops,
  round(sum(d.on_time_rate * d.n_measured) / sum(d.n_measured) * 100, 1) as on_time_pct
from fct_station_daily d join dim_station s on d.eva = s.eva
group by s.station_name having sum(d.n_stops) > 20000 order by on_time_pct limit 5
-- ICE vs regional trains
select train_type, round(sum(on_time_rate * n_measured) / sum(n_measured) * 100, 1) as on_time_pct,
  round(sum(avg_delay_min * n_measured) / sum(n_measured), 1) as avg_delay,
  round(sum(n_canceled) / sum(n_stops) * 100, 1) as canceled_pct
from fct_train_type_daily where train_type in ('ICE', 'RE', 'RB') group by train_type
-- One station (eva from find_station), worst days
select service_date, n_stops, round(on_time_rate * 100, 1) as on_time_pct,
  round(avg_delay_min, 1) as avg_delay
from fct_station_daily where eva in ('08000207') order by on_time_rate limit 3"""

COVERAGE_SQL = "select min(service_date), max(service_date), count(distinct eva) from fct_station_daily"


def coverage_note(run_query: Callable[[str], QueryResult] = run_sql) -> str:
    """One line on what the data covers, so the model does not guess dates."""
    res = run_query(COVERAGE_SQL)
    if res.error or not res.rows:
        return ""
    first, last, stations = res.rows[0]
    return f"The data covers {first} to {last} and {stations} stations."


FINAL_NUDGE = "You have no more tool calls. Answer now, using only the query results above."
GROUND_NUDGE = (
    "Your answer has numbers that are in no query result: {nums}. Do not compute or guess numbers: "
    "call run_sql to get them (aggregate in SQL), then write the full answer again. "
    "Do not mention this check."
)
AGGREGATE_NUDGE = (
    "Your last query returned more rows than you can see, so do not summarise them yourself. "
    "Run one query that computes the figures in SQL (weighted, one row per item), then write the full "
    "answer again. Do not mention this check."
)


class AgentState(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]
    queries: Annotated[list[dict], operator.add]
    tool_calls: int
    ground_retries: int
    unverified: list[str]


def _strip_think(text: str) -> str:
    """Drop Qwen3 reasoning, also when only the closing tag made it into the content."""
    text = re.sub(r"<think>.*?</think>", "", text or "", flags=re.S)
    return text.rsplit("</think>", 1)[-1].strip()


def build_graph(
    llm,
    run_query: Callable[[str], QueryResult] = run_sql,
    max_tool_calls: int = MAX_TOOL_CALLS,
    note: str = "",
):
    """Compile the agent. `llm` is a LangChain chat model with tool calling (ChatOllama in practice).
    `note` (e.g. coverage_note()) is appended to the system prompt."""
    system = SystemMessage(f"{SYSTEM_PROMPT}\n\n{note}".strip())

    @tool
    def run_sql_tool(query: str) -> str:
        """Run one read-only Databricks SQL SELECT on the gold tables and return the rows as a table."""
        return run_query(query).to_text()

    @tool
    def find_station_tool(name: str) -> str:
        """Find stations by name (any spelling: Köln, Koeln, Koln). Returns eva, station_name, n_stops."""
        return find_station(name, run_query).to_text()

    @tool
    def station_summary_tool(name: str, start_date: str = "", end_date: str = "") -> str:
        """How one station did: weighted on-time %, delay, cancellations, worst and best day.
        Dates are optional, YYYY-MM-DD."""
        return station_summary(name, start_date, end_date, run_query).to_text()

    run_sql_tool.name = "run_sql"
    find_station_tool.name = "find_station"
    station_summary_tool.name = "station_summary"
    llm_tools = llm.bind_tools([run_sql_tool, find_station_tool, station_summary_tool])
    executors = {
        "run_sql": lambda args: _linted(str(args.get("query", ""))),
        "find_station": lambda args: find_station(str(args.get("name", "")), run_query),
        "station_summary": lambda args: station_summary(
            str(args.get("name", "")),
            str(args.get("start_date") or ""),
            str(args.get("end_date") or ""),
            run_query,
        ),
    }

    def _linted(sql: str) -> QueryResult:
        problem = lint_sql(sql)
        if problem:
            return QueryResult(sql=sql, columns=[], rows=[], error=problem)
        return run_query(sql)

    def model(state: AgentState):
        reply = llm_tools.invoke([system, *state["messages"]])
        return {"messages": [reply]}

    def tools(state: AgentState):
        calls = state["messages"][-1].tool_calls
        out, queries = [], []
        for call in calls:
            run = executors.get(call["name"])
            if run is None:
                text = f"ERROR: unknown tool {call['name']}; use run_sql, find_station or station_summary"
            else:
                res = run(call.get("args") or {})
                text = res.to_text(max_rows=SHOWN_ROWS)
                if len(res.rows) > SHOWN_ROWS:
                    text += "\n" + MANY_ROWS_HINT
                queries.append(
                    {"tool": call["name"], "sql": res.sql, "ok": res.error is None, "rows": len(res.rows)}
                )
            out.append(ToolMessage(content=text, tool_call_id=call["id"], name=call["name"]))
        return {"messages": out, "queries": queries, "tool_calls": state.get("tool_calls", 0) + len(calls)}

    def final(state: AgentState):
        reply = llm.invoke([system, *state["messages"], HumanMessage(FINAL_NUDGE)])
        return {"messages": [reply]}

    def check(state: AgentState):
        """Send the answer back once if it states numbers no tool result contains,
        or if it summarises a long, cut-off result (mental math over rows it never fully saw)."""
        msgs = state["messages"]
        question = next((m.content for m in msgs if isinstance(m, HumanMessage)), "")
        sources = [note, question] + [m.content for m in msgs if isinstance(m, ToolMessage)]
        bad = ungrounded(_strip_think(msgs[-1].content), sources)
        last_tool = next((m for m in reversed(msgs) if isinstance(m, ToolMessage)), None)
        from_long_result = last_tool is not None and last_tool.content.endswith(MANY_ROWS_HINT)
        retries = state.get("ground_retries", 0)
        if (bad or from_long_result) and retries < 1 and state.get("tool_calls", 0) < max_tool_calls:
            text = GROUND_NUDGE.format(nums=", ".join(bad)) if bad else AGGREGATE_NUDGE
            return {"messages": [HumanMessage(text)], "ground_retries": retries + 1}
        return {"unverified": bad}

    def after_model(state: AgentState) -> str:
        last = state["messages"][-1]
        if not getattr(last, "tool_calls", None):
            return "check"
        return "tools" if state.get("tool_calls", 0) < max_tool_calls else "final"

    def after_check(state: AgentState) -> str:
        return "model" if isinstance(state["messages"][-1], HumanMessage) else END

    g = StateGraph(AgentState)
    g.add_node("model", model)
    g.add_node("tools", tools)
    g.add_node("final", final)
    g.add_node("check", check)
    g.add_edge(START, "model")
    g.add_conditional_edges("model", after_model, ["tools", "final", "check"])
    g.add_edge("tools", "model")
    g.add_edge("final", "check")
    g.add_conditional_edges("check", after_check, ["model", END])
    return g.compile()


def ask(question: str, graph) -> dict:
    """Run one question. Returns {"answer", "queries", "tool_calls", "unverified"}.

    `unverified` lists numbers in the answer that no query result backs up (should be empty)."""
    state = graph.invoke(
        {
            "messages": [HumanMessage(question)],
            "queries": [],
            "tool_calls": 0,
            "ground_retries": 0,
            "unverified": [],
        }
    )
    last = next((m for m in reversed(state["messages"]) if isinstance(m, AIMessage)), None)
    answer = _strip_think(last.content if last else "")
    return {
        "answer": answer,
        "queries": state["queries"],
        "tool_calls": state["tool_calls"],
        "unverified": state.get("unverified", []),
    }
