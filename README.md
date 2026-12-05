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

All layers are Delta tables in Unity Catalog: catalog `workspace`, schemas `db_bronze`, `db_silver`, `db_gold`. Raw files are downloaded on the laptop and uploaded to a Unity Catalog volume, because Free Edition only allows outbound internet to a few trusted domains. Airflow runs the chain every day; the agent only reads gold tables.

| Layer | Built with | Tables |
| --- | --- | --- |
| Bronze | PySpark | `bronze_stops`, `bronze_live_changes`, `bronze_weather_hourly` |
| Silver | dbt | `stg_stops`, `stg_weather`, `dim_station`, `dim_train_type`, `dim_date` |
| Gold | dbt | `fct_train_stops`, `mart_station_daily_delays`, `mart_train_type_punctuality`, `mart_delay_by_hour_weekday`, `mart_cancellations`, `mart_line_reliability`, `mart_delay_vs_weather` |

## Tech stack

| Layer | Tool |
| --- | --- |
| Ingestion | Python, Hugging Face Hub, Databricks CLI |
| Processing | PySpark on Databricks serverless |
| Storage / warehouse | Delta Lake + Unity Catalog, SQL warehouse |
| Transformation | dbt-core + dbt-databricks |
| Orchestration | Apache Airflow (Docker) + Databricks provider |
| Local testing | PySpark local mode + DuckDB on a small sample |
| LLM | Qwen3 4B/8B, fine-tuned with Unsloth + TRL (QLoRA), served by Ollama |
| Delay predictor | LightGBM + MLflow |
| Agent | LangGraph + databricks-sql-connector |
| UI (v1–v2) | Streamlit, calling the agent and predictor as plain Python |
| UI (later) | FastAPI backend + Next.js (React, TypeScript, Tailwind, MapLibre, Recharts) |
| Dev tools | Docker, GitHub Actions, pytest, ruff, sqlfluff |

## Repo layout

```
ingestion/          download archive, upload to Databricks, fetch weather
databricks/         setup SQL (schemas, volume)
spark/              PySpark jobs -> bronze Delta
dbt/                silver + gold models, tests, snapshot
airflow/            docker-compose, DAGs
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

Requires Python 3.11+, Java 17 or 21 (for local PySpark), the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) and Docker.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in Databricks and DB API credentials
```

## Roadmap

**Version 1: data pipeline + agent**

1. Data and bronze: Databricks setup, download 1 month, upload, PySpark job to bronze Delta; first CI workflow.
2. dbt silver and gold: staging, dimensions, facts, marts, tests.
3. Weather join: Bright Sky hourly weather for the top stations, weather mart.
4. Airflow: Docker setup and the daily DAG.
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

Code: MIT. Archive data: CC BY 4.0 (piebro/deutsche-bahn-data). Weather: DWD terms of use.
