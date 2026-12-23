"""The agent loop with a scripted fake model: no Ollama, no Databricks."""

from langchain_core.messages import AIMessage, SystemMessage, ToolMessage

from agent.graph import FINAL_NUDGE, _strip_think, ask, build_graph
from agent.sql_tools import QueryResult, check_sql


class FakeLLM:
    """Replies from a script; records what it was sent."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.seen = []
        self.tools = None

    def bind_tools(self, tools):
        self.tools = tools
        return self

    def invoke(self, messages):
        self.seen.append(messages)
        return self.replies.pop(0)


def call(sql, i=1):
    return AIMessage(content="", tool_calls=[{"name": "run_sql", "args": {"query": sql}, "id": f"c{i}"}])


def fake_runner(log):
    def run(sql):
        log.append(sql)
        if "nope" in sql:
            return QueryResult(sql=sql, columns=[], rows=[], error="UNRESOLVED_COLUMN nope")
        return QueryResult(sql=check_sql(sql), columns=["weather_class", "pct"], rows=[["heavy_rain", 66.7]])

    return run


def test_query_then_answer():
    llm = FakeLLM([call("select weather_class, pct from mart_delay_by_weather"), AIMessage("66.7% on time.")])
    ran = []
    out = ask("Does rain matter?", build_graph(llm, fake_runner(ran)))
    assert out["answer"] == "66.7% on time."
    assert out["tool_calls"] == 1 and len(ran) == 1
    assert out["queries"][0]["ok"] and "workspace.db_gold.mart_delay_by_weather" in out["queries"][0]["sql"]
    assert [t.name for t in llm.tools] == ["run_sql", "find_station", "station_summary"]
    assert out["unverified"] == []
    assert isinstance(llm.seen[0][0], SystemMessage) and "fct_station_daily" in llm.seen[0][0].content
    tool_msg = llm.seen[1][-1]
    assert isinstance(tool_msg, ToolMessage) and "heavy_rain" in tool_msg.content


def test_error_goes_back_to_model_for_retry():
    llm = FakeLLM(
        [call("select nope from dim_station", 1), call("select eva from dim_station", 2), AIMessage("ok")]
    )
    out = ask("q", build_graph(llm, fake_runner([])))
    assert [q["ok"] for q in out["queries"]] == [False, True]
    assert "UNRESOLVED_COLUMN" in llm.seen[1][-1].content


def test_budget_forces_a_final_answer_without_tools():
    llm = FakeLLM([call("select 1 from dim_station", i) for i in range(3)] + [AIMessage("best effort")])
    ran = []
    out = ask("q", build_graph(llm, fake_runner(ran), max_tool_calls=2))
    assert out["answer"] == "best effort"
    assert len(ran) == 2  # third call was not executed
    assert llm.seen[-1][-1].content == FINAL_NUDGE


def test_answer_without_tools_is_allowed():
    out = ask("hi", build_graph(FakeLLM([AIMessage("Hello! Ask me about delays.")]), fake_runner([])))
    assert out["answer"].startswith("Hello") and out["queries"] == []


def test_strip_think():
    assert _strip_think("<think>hmm</think>\n\nYes.") == "Yes."
    assert _strip_think("reasoning without opening tag\n</think>\n\nYes.") == "Yes."
    assert _strip_think("Plain.") == "Plain."


def test_find_station_tool_then_sql():
    find = AIMessage(
        content="", tool_calls=[{"name": "find_station", "args": {"name": "Muenchen"}, "id": "f"}]
    )
    llm = FakeLLM([find, call("select * from fct_station_daily where eva = '08098263'"), AIMessage("done")])
    ran = []
    out = ask("Muenchen?", build_graph(llm, fake_runner(ran)))
    assert [q["tool"] for q in out["queries"]] == ["find_station", "run_sql"]
    assert "'%munchen%'" in ran[0] and "dim_station" in ran[0]


def test_unknown_tool_is_reported_not_run():
    bad = AIMessage(content="", tool_calls=[{"name": "drop_all", "args": {}, "id": "x"}])
    llm = FakeLLM([bad, AIMessage("sorry")])
    ran = []
    out = ask("q", build_graph(llm, fake_runner(ran)))
    assert not ran and out["queries"] == []
    assert "unknown tool" in llm.seen[1][-1].content


def test_averaging_a_rate_is_sent_back_with_a_hint():
    llm = FakeLLM([call("select avg(on_time_rate) from fct_station_daily"), AIMessage("ok")])
    ran = []
    out = ask("q", build_graph(llm, fake_runner(ran)))
    assert not ran and out["queries"][0]["ok"] is False
    assert "n_measured" in llm.seen[1][-1].content


def test_invented_numbers_get_one_retry():
    llm = FakeLLM(
        [
            AIMessage("Köln had 30% on time and 18.5 min delay."),  # no query: invented
            call("select weather_class, pct from mart_delay_by_weather"),
            AIMessage("Heavy rain: 66.7% on time."),
        ]
    )
    ran = []
    out = ask("Köln?", build_graph(llm, fake_runner(ran)))
    assert "30, 18.5" in llm.seen[1][-1].content  # the nudge names the numbers
    assert len(ran) == 1 and out["answer"] == "Heavy rain: 66.7% on time." and out["unverified"] == []


def test_still_invented_after_retry_is_flagged_not_looped():
    llm = FakeLLM([AIMessage("It was 42.4%."), AIMessage("Really, 42.4%.")])
    out = ask("q", build_graph(llm, fake_runner([])))
    assert out["answer"] == "Really, 42.4%." and out["unverified"] == ["42.4"]
    assert len(llm.seen) == 2


def test_long_results_warn_against_mental_math():
    def many(sql):
        return QueryResult(sql=sql, columns=["d", "pct"], rows=[[i, 80.0 + i / 10] for i in range(40)])

    llm = FakeLLM(
        [
            call("select service_date, on_time_rate from fct_station_daily", 1),
            AIMessage("ok"),  # answered straight from a cut-off result: sent back once
            call("select 1 from fct_station_daily", 2),
            AIMessage("ok again"),  # still a long result, but the one retry is spent
        ]
    )
    out = ask("q", build_graph(llm, many))
    assert "aggregates in SQL" in llm.seen[1][-1].content
    assert "computes the figures in SQL" in llm.seen[2][-1].content
    assert out["answer"] == "ok again"


def test_station_summary_tool_passes_dates():
    summ = AIMessage(
        content="",
        tool_calls=[
            {
                "name": "station_summary",
                "args": {"name": "Köln Hbf", "start_date": "2026-11-10", "end_date": None},
                "id": "s",
            }
        ],
    )
    llm = FakeLLM([summ, AIMessage("66.7%")])
    ran = []
    out = ask("Köln?", build_graph(llm, fake_runner(ran)))
    assert out["queries"][0]["tool"] == "station_summary"
    assert "'%koln%'" in ran[0] and "service_date >= '2026-11-10'" in ran[0] and "<=" not in ran[0]
