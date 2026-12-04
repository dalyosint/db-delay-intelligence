# Deutsche Bahn Delay Intelligence

A free, local data platform that collects German train delays and weather, cleans them with PySpark, models them with dbt into bronze/silver/gold layers on DuckDB, runs daily with Airflow, and answers plain-English questions through a LangGraph agent powered by a fine-tuned open-source LLM (Qwen3 via Ollama).

Example questions:

- Which ICE lines were least punctual in München Hbf last month?
- Are trains in Hamburg later when it snows or when it is below 0 °C?
- What share of S-Bahn stops in Berlin were cancelled on weekends?
- Why did last night's pipeline run fail, and how do I fix it?

## Data sources

| Source | Format | Access |
| --- | --- | --- |
| [DB historical archive](https://huggingface.co/datasets/piebro/deutsche-bahn-data) (Hugging Face, CC BY 4.0) | Monthly Parquet | Direct download |
| [DB Timetables API](https://developers.deutschebahn.com) | XML over REST | Free account, 60 req/min |
| [DWD weather via Bright Sky](https://brightsky.dev/) | JSON | No key |

## Architecture

![Architecture](docs/architecture.png)

```mermaid
flowchart LR
    A["<b>DB archive</b><br/>monthly Parquet, HF"] --> S
    B["<b>DB live API</b><br/>Timetables, hourly"] --> S
    C["<b>DWD weather</b><br/>via Bright Sky"] --> S
    S["<b>PySpark</b><br/>clean, dedupe<br/>Bronze Parquet"] --> SV

    subgraph DBT["dbt on DuckDB"]
        SV["<b>Silver</b><br/>typed stops, dims"] --> G["<b>Gold</b><br/>marts + tests"]
    end

    G -- SQL --> AG["<b>LangGraph agent</b><br/>tools: SQL, Airflow,<br/>failure logs"]
    UI["<b>Streamlit chat</b><br/>you ask here"] <--> AG
    AG <--> M["<b>Fine-tuned Qwen3</b><br/>QLoRA, in Ollama"]

    AF["<b>Airflow</b>: one daily DAG runs ingest, Spark, dbt build and tests"]
    C -.- AF
    S -.- AF
    DBT -.- AF
    AG -. "triggers runs, reads logs" .-> AF

    style M fill:#e3eefb,stroke:#2b6fd6,stroke-width:2px
    style AF fill:#ececea
```

Data moves left to right through bronze, silver and gold. Airflow runs the chain every day; the agent only reads gold tables, and can trigger pipeline runs and read their logs.

## Repo layout

```
ingestion/   download archive, poll DB API, fetch weather
spark/       PySpark jobs -> bronze Parquet
dbt/         dbt project: silver + gold models, tests, snapshot
airflow/     docker-compose, Dockerfile, DAGs
llm/         dataset generation, QLoRA training, evaluation
agent/       LangGraph agent and tools
app/         Streamlit chat + charts
docs/        architecture diagram
tests/       pytest
data/        local data (git-ignored)
```

## Setup

Requires Python 3.11+ and Java 17 (for PySpark). Docker is needed for Airflow.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # add DB API credentials
```

Fine-tuning dependencies (`requirements-llm.txt`) are meant for a GPU machine such as Colab or Kaggle:

```bash
pip install -r requirements-llm.txt
```

## Build phases

1. Data and bronze: download 3 months of the archive, PySpark job to bronze, data profile.
2. dbt silver and gold: staging, dimensions, facts, marts, tests.
3. Weather join: Bright Sky hourly weather for top stations.
4. Airflow: Docker setup and the daily DAG.
5. Live API (optional): poll DB Timetables for ~20 big stations hourly.
6. Agent with base model: LangGraph tools end to end with Qwen3 in Ollama.
7. Fine-tuning: question-to-SQL dataset, QLoRA training, compare with base model.
8. UI and README: Streamlit app, architecture diagram, results table.

## License

Code: MIT. Archive data: CC BY 4.0 (piebro/deutsche-bahn-data). Weather: DWD terms of use.
