# E-Commerce Real-Time Analytics Pipeline

A production-style, end-to-end data engineering project that simulates an e-commerce platform and streams its activity through a modern data stack into a live business intelligence dashboard.

Events are generated locally, streamed through **Kafka**, processed by **Spark Structured Streaming**, stored in **PostgreSQL** and **Delta Lake**, transformed by **dbt**, orchestrated by **Airflow**, and visualized in **Streamlit**.

## Architecture

```
LOCAL (Python)                          DOCKER COMPOSE STACK
──────────────                          ────────────────────

┌──────────────────┐
│ Event Generator  │  page_view / add_to_cart / purchase
│ (Faker + Kafka)  │──────────────┐
└──────────────────┘              │
                                  ▼
                        ┌──────────────────┐
                        │      Kafka       │  topic: ecommerce-events
                        │  (3 partitions)  │  port: 9092
                        └────────┬─────────┘
                                 │
                                 ▼
                        ┌──────────────────┐
                        │  Spark Streaming │  master + worker + job
                        │  (PySpark 3.4)   │  trigger: 15 seconds
                        └────────┬─────────┘
                                 │
                   ┌─────────────┴─────────────┐
                   ▼                           ▼
          ┌─────────────────┐        ┌─────────────────┐
          │   Delta Lake    │        │   PostgreSQL    │
          │   ./delta/      │        │   raw_events    │
          └─────────────────┘        └────────┬────────┘
                                               │
                                               ▼
                                      ┌─────────────────┐
                                      │     dbt Core    │  loop: 5 min
                                      │ staging → marts │  + tests
                                      └────────┬────────┘
                                               │
                  ┌────────────────────────────┼────────────────────────┐
                  ▼                            ▼                        ▼
         ┌─────────────────┐         ┌─────────────────┐      ┌─────────────────┐
         │  mart_revenue   │         │  mart_funnel    │      │   stg_events    │
         └─────────────────┘         └─────────────────┘      └─────────────────┘
                  │
LOCAL (Python)    │
──────────────    │
┌──────────────────┐
│   Streamlit      │◄──────────────────────────────────────────────────┘
│   Dashboard       │  auto-refresh
│   (Plotly charts) │
└──────────────────┘

ORCHESTRATION (Docker)
──────────────────────
┌──────────────────┐    triggers dbt every 5 min
│      Airflow      │───────────────────────────► dbt run + dbt test
│    port: 8081      │
└──────────────────┘
```

**Execution model:** only the **event generator** and the **dashboard** run locally as plain Python processes. Everything else — Kafka, Zookeeper, Spark (master/worker/job), PostgreSQL, dbt, and Airflow — runs in Docker. This is why some connections use `localhost` and others use internal Docker hostnames (`kafka:29092`, `postgres:5432`, `spark-master:7077`).

## What it demonstrates

- Realistic event simulation (weighted event types, multi-category product catalog)
- Decoupled streaming ingestion via Kafka
- Dual-sink stream processing (relational + lakehouse) with Spark Structured Streaming
- Declarative, tested SQL transformations with dbt
- Dual orchestration: dbt's own scheduling loop *and* an independent Airflow DAG
- A live, auto-refreshing analytics dashboard

## Project Structure

```
e-commerce pipeline/
├── docker-compose.yml          # Kafka, Zookeeper, Postgres, Spark, dbt, Airflow
├── .env.example                # Environment variable template (local apps only)
├── .env                        # Local environment config (gitignored)
├── generator/
│   ├── event_generator.py      # Kafka event producer (runs locally)
│   └── requirements.txt
├── spark/
│   ├── stream_processor.py     # Structured Streaming job
│   └── requirements.txt
├── dbt/
│   ├── Dockerfile
│   ├── entrypoint.sh           # staging → marts → test, looped every 5 min
│   ├── profiles.yml
│   ├── dbt_project.yml
│   └── models/
│       ├── staging/
│       │   ├── stg_events.sql
│       │   └── schema.yml
│       └── marts/
│           ├── mart_revenue.sql
│           ├── mart_funnel.sql
│           └── schema.yml
├── airflow/
│   ├── Dockerfile
│   └── dags/
│       └── dbt_pipeline.py     # Postgres check → staging → marts → tests
├── dashboard/
│   ├── app.py                  # Streamlit BI dashboard (runs locally)
│   ├── requirements.txt
│   └── .streamlit/config.toml  # Dark theme, wide layout
├── postgres/
│   └── init/
│       └── 01_init.sql         # raw_events table schema
├── scripts/
│   ├── connection_audit.py     # Verifies host ↔ container connectivity
│   └── connection_audit.sh
├── delta/                      # Delta Lake storage (Docker volume)
└── README.md
```

## Prerequisites

- **Docker Desktop**, running
- **Python 3.9+** (for the local generator and dashboard)
- **8 GB RAM** recommended (Kafka + Spark + Airflow are memory-hungry)
- **Git** (optional, for cloning)

### Ports used

| Service       | Port |
|---------------|------|
| Kafka         | 9092 |
| Zookeeper     | 2181 |
| PostgreSQL    | 5433 (host) → 5432 (container) |
| Spark UI      | 8080 |
| Airflow UI    | 8081 |
| Streamlit     | 8501 |

> Postgres is published on host port **5433**, not 5432, to avoid clashing with a local PostgreSQL install you may already have running. Inside Docker, services still talk to it on the standard 5432.

## Getting Started

1. **Clone and configure**
   ```bash
   git clone <repo-url>
   cd "e-commerce pipeline"
   cp .env.example .env
   ```

2. **Start the Docker stack**
   ```bash
   docker compose up -d
   ```
   This brings up Zookeeper, Kafka, Postgres, Spark (master/worker/job), dbt, and Airflow. Give it a minute or two — Spark and Airflow are slow to become healthy.

3. **Install local dependencies**
   ```bash
   pip install -r generator/requirements.txt
   pip install -r dashboard/requirements.txt
   ```

4. **Start the event generator** (in its own terminal)
   ```bash
   python generator/event_generator.py
   ```
   This publishes simulated `page_view`, `add_to_cart`, and `purchase` events to Kafka.

5. **Start the dashboard** (in another terminal)
   ```bash
   streamlit run dashboard/app.py
   ```
   Open `http://localhost:8501`.

6. **(Optional) Verify connectivity**
   ```bash
   python scripts/connection_audit.py
   ```

7. **Explore the other UIs**
   - Spark Master UI: `http://localhost:8080`
   - Airflow UI: `http://localhost:8081` (default login `admin` / `admin`)

## How data flows

1. The generator creates an event locally and publishes it to the `ecommerce-events` Kafka topic.
2. Spark Structured Streaming consumes the stream in 15-second micro-batches, validates the schema, and writes to both Delta Lake (`./delta/events`) and PostgreSQL (`raw_events`).
3. dbt reads `raw_events`, builds `stg_events` (cleaned/typed view), then builds the `mart_revenue` and `mart_funnel` tables, then runs schema tests — repeating this every 5 minutes via its own loop, in parallel with an Airflow DAG doing the same thing on its own schedule.
4. The dashboard queries the marts and refreshes automatically to show live KPIs.

## Key tables

| Table | Description |
|---|---|
| `raw_events` | Landing table written directly by Spark |
| `stg_events` | dbt staging view — cleans nulls, normalizes types |
| `mart_revenue` | Hourly revenue by category, with a rolling 1-hour window |
| `mart_funnel` | Per-category cart rate, purchase rate, and overall conversion |
| `delta/events` | Partitioned Delta Lake copy of the raw event stream |

## Stopping everything

```bash
docker compose down
```
Add `-v` to also remove the Postgres volume if you want a clean slate.