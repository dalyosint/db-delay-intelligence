"""Ask the agent a question from the terminal.

    python -m agent.ask "Which big station had the worst punctuality?"
    python -m agent.ask --show-sql "Does heavy rain make trains late?"
    python -m agent.ask --model qwen3:4b --think "..."   # thinking model, much slower

Needs Ollama running with the model pulled (ollama pull qwen3:4b-instruct) and Databricks auth
(CLI profile) plus DATABRICKS_WAREHOUSE_ID in .env.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

DEFAULT_MODEL = "qwen3:4b-instruct"  # non-thinking 2507 build: faster tool calls


def make_llm(model: str, think: bool = False):
    from langchain_ollama import ChatOllama

    return ChatOllama(
        model=model,
        base_url=os.environ.get("OLLAMA_HOST", "http://localhost:11434"),
        temperature=0,
        reasoning=think,
        num_ctx=8192,
        keep_alive="10m",
    )


def main(argv: list[str] | None = None) -> int:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    p = argparse.ArgumentParser(description="Ask the DB delay agent a question.")
    p.add_argument("question", nargs="+")
    p.add_argument("--model", default=os.environ.get("OLLAMA_MODEL", DEFAULT_MODEL))
    p.add_argument(
        "--think", action="store_true", help="let a thinking model (--model qwen3:4b) reason first; slower"
    )
    p.add_argument("--show-sql", action="store_true")
    args = p.parse_args(argv)

    from agent.graph import ask, build_graph, coverage_note

    start = time.monotonic()
    graph = build_graph(make_llm(args.model, args.think), note=coverage_note())
    result = ask(" ".join(args.question), graph)
    if args.show_sql:
        for i, q in enumerate(result["queries"], 1):
            status = f"{q['rows']} rows" if q["ok"] else "error"
            print(f"-- query {i} ({status})\n{q['sql']}\n", file=sys.stderr)
    print(result["answer"])
    if result["unverified"]:
        print(f"\n[warning: not backed by any query result: {', '.join(result['unverified'])}]")
    print(
        f"\n[{args.model}, {len(result['queries'])} queries, {time.monotonic() - start:.0f}s]",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
