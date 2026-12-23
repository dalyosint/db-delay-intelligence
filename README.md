# Deutsche Bahn Delay Intelligence

An end-to-end, free data platform on **Databricks Free Edition** that collects German train delays and weather, cleans them with PySpark, models them with dbt into bronze, silver and gold layers, runs daily with Airflow, and lets you ask questions in plain English (or German) through an agent powered by a fine-tuned open-source LLM.

Questions the finished project answers:

- Which ICE lines were least punctual in München Hbf last month?
- Are trains in Hamburg later when it snows or when it is below 0 °C?
- What share of S-Bahn stops in Berlin were cancelled on weekends?
- Why did last night's pipeline run fail, and how do I fix it?

## Data sources

| Source | What it gives | Format | Access |
| --- | --- | --- | --- |
| [DB historical archive](https://huggingface.co/datasets/piebro/deutsche-bahn-data) (Hugging Face) | Every stop at German stations: planned/actual time, delay, cancellations, train type, line, destination | Monthly Parquet, CC BY 4.0 | Direct download |
| [DB Timetables API](https://developers.deutschebahn.com) | Live plan and changes per station and hour | XML over REST | Free account, 60 req/min |
| [DWD weather via Bright Sky](https://brightsky.dev/) | Hourly temperature, precipitation, wind, conditions | JSON | No key, DWD terms apply |

## Architecture

![Architecture](docs/architecture.png)

```mermaid
flowchart LR
    A["<b>DB archive</b><br/>monthly Parquet, HF"] --> S
    B["<b>DB live API</b><br/>Timetables, hourly"] --> S
    C["<b>DWD weather</b><br/>via Bright Sky"] --> S
    S["<b>PySpark</b><br/>on Databricks<br/>Bronze Delta table"] --> SV

    subgraph DBT["dbt on Databricks"]
        SV["<b>Silver</b><br/>Delta: stops, dims"] --> G["<b>Gold</b><br/>Delta marts + tests"]
    end

    G -- SQL --> AG["<b>LangGraph agent</b><br/>tools: SQL, Airflow,<br/>failure logs"]
    UI["<b>Streamlit chat</b><br/>you ask here"] <--> AG
    AG <--> M["<b>Fine-tuned Qwen3</b><br/>QLoRA, in Ollama"]

    AF["<b>Airflow (laptop)</b>: daily DAG triggers upload, Spark job, dbt"]
    C -.- AF
    S -.- AF
    DBT -.- AF
    AG -. "triggers runs, reads logs" .-> AF

    style M fill:#e3eefb,stroke:#2b6fd6,stroke-width:2px
    style AF fill:#ececea
```

All layers are Delta tables in Unity Catalog: catalog `workspace`, schemas `db_bronze`, `db_silver`, `db_gold`. Raw files are downloaded on the laptop and uploaded to a Unity Catalog volume, because Free Edition only allows outbound internet to a few trusted domains. Airflow runs the chain (monthly for the archive, daily once the live API is added); the agent only reads gold tables.

| Layer | Built with | Tables (built) | Planned |
| --- | --- | --- | --- |
| Bronze | PySpark, raw files | `bronze_stops`; weather Parquet files in the volume (read by dbt) | `bronze_live_changes` |
| Silver | dbt | `silver_stops`, `silver_weather_hourly`, `int_stops_with_weather` (view), seed `station_coordinates` | `dim_train_type`, `dim_date` |
| Gold | dbt | `dim_station` (with lat/lon), `fct_station_daily`, `fct_train_type_daily`, `fct_station_weather_hourly`, `mart_delay_by_weather`, snapshot `snap_station_names` | `mart_delay_by_hour_weekday`, `mart_line_reliability` |

## Tech stack

| Layer | Tool |
| --- | --- |
| Ingestion | Python, Hugging Face Hub, Databricks CLI |
| Processing | PySpark on Databricks serverless |
| Storage / warehouse | Delta Lake + Unity Catalog, SQL warehouse |
| Transformation | dbt-core + dbt-databricks |
| Orchestration | Apache Airflow 3 (own venv on the laptop), Databricks SDK to trigger jobs |
| Local testing | PySpark local mode + DuckDB on a small sample |
| LLM | Qwen3 4B in Ollama (base model in v1; fine-tuned with Unsloth + TRL QLoRA in v2) |
| Delay predictor | LightGBM + MLflow |
| Agent | LangGraph + databricks-sql-connector |
| Agent | LangGraph, langchain-ollama, sqlglot as the SQL guard |
| UI (v1–v2) | Streamlit, calling the agent and predictor as plain Python |
| UI (later) | FastAPI backend + Next.js (React, TypeScript, Tailwind, MapLibre, Recharts) |
| Dev tools | Docker, GitHub Actions, pytest, ruff, sqlfluff |

## Repo layout

```
ingestion/          download archive, upload to Databricks, fetch weather
databricks/         setup SQL (schemas, volume)
spark/              PySpark jobs -> bronze Delta
dbt/                silver + gold models, tests, snapshot
airflow/            DAGs, airflow.sh launcher (config, db, logs stay local)
orchestration/      helpers the DAG calls (month logic, trigger a Databricks job)
ml/                 delay predictor (LightGBM + MLflow)
llm/                tool-calling dataset, QLoRA training, evaluation
agent/              LangGraph agent, tools, data quality watchdog
app/                Streamlit UI (thin: no business logic)
api/                FastAPI backend (later, for the Next.js migration)
web/                Next.js frontend (later)
tests/              pytest
.github/workflows/  CI/CD
databricks.yml      Databricks Asset Bundle (jobs)
docs/               architecture diagram, screenshots
```

## Setup

Requires Python 3.11+, Java 17 or 21 (for local PySpark), and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) (`databricks auth login`).

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in Databricks and DB API credentials

# Airflow in its own venv (its pins clash with dbt)
python3.12 -m venv .venv-airflow
.venv-airflow/bin/pip install -r requirements-airflow.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
./airflow/airflow.sh db migrate
```

## Run the pipeline

```bash
./airflow/airflow.sh standalone        # UI on http://localhost:8080 (password in airflow/simple_auth_manager_passwords.json.generated)
./airflow/airflow.sh dags test db_monthly_pipeline -c '{"month": "2026-11"}'   # one run, no scheduler
./dbt/dbt.sh build                     # only dbt (silver, gold, snapshot, tests)
```

DAG `db_monthly_pipeline`: resolve month → download → upload to the volume → Databricks job `bronze_stops` → `dbt build`,
with `fetch_weather` (Bright Sky, top 200 stations) running in parallel before `dbt build`.
It runs on the 3rd of each month for the previous month; every step is safe to re-run.

## Ask the agent

```bash
ollama pull qwen3:4b-instruct          # ~2.5 GB, fits an 8 GB Mac
python -m agent.ask "Does heavy rain make trains late?"
python -m agent.ask --show-sql "Wie pünktlich war München Hbf im November?"
```

A LangGraph loop around Qwen3 (non-thinking 4B build, in Ollama) with three tools:
`station_summary` (weighted figures for one station), `find_station` (spelling-tolerant name → eva ids)
and `run_sql` (any SELECT). Guard rails, all in code, not in the prompt:

- **Read-only, gold only:** `check_sql` (sqlglot) accepts one SELECT over the five gold tables, blocks
  table functions and calls like `read_files`, `http_request`, `ai_query`, and caps results at 200 rows.
- **Correct maths:** `avg()` of a rate is sent back with the weighted formula to use instead.
- **No invented numbers:** every number in the answer must appear in a tool result; if not, the agent
  is sent back once, and any number still unsupported is flagged as unverified.

## Roadmap

**Version 1: data pipeline + agent**

1. Data and bronze: Databricks setup, download 1 month, upload, PySpark job to bronze Delta; first CI workflow.
2. dbt silver and gold: staging, dimensions, facts, marts, tests.
3. Weather join: Bright Sky hourly weather for the top stations, weather mart.
4. Airflow: monthly DAG on the laptop (download → upload → bronze job → dbt). Daily runs come with the live DB API.
5. Agent with a base model: LangGraph query tools and data quality watchdog, Qwen3 in Ollama.
6. Streamlit app: Ask (chat) and Pipeline health pages.

**Version 2: ML and fine-tuning**

7. Delay predictor: LightGBM + MLflow, `predict_delay` tool.
8. Fine-tuning: English/German tool-calling dataset, QLoRA, base vs fine-tuned results.
9. Streamlit page "Will my train be late?".

**Version 3: web app + newsletter**

10. Migration: FastAPI wraps the same agent, predictor and watchdog functions; Next.js frontend with the three pages and a map of Germany; Streamlit retired.
11. "DB Punctuality Weekly": LLM-written weekly issue sent by email, with a signup form in the Next.js app.

**UI rule:** Streamlit pages only call functions from `agent/` and `ml/` and draw the results. All logic stays in those packages, so the later FastAPI layer wraps them without rewriting anything.

## License

Code: MIT. Archive data: CC BY 4.0 (piebro/deutsche-bahn-data). Weather: DWD terms of use. Station coordinates: Wikidata (CC0).
