# PayPulse Lite

Real-time payment rail monitoring built on Kafka, Spark Structured Streaming and HBase. It catches silent bank degradation, missing settlements and likely payment failures as they happen.

## Features

- Live event stream (payments, bank responses, settlements, device logs, clickstream) through Kafka
- Validation, standardization and deduplication, with bad records quarantined and tagged with reason codes
- Window-based bank health monitoring (1-minute tumbling, 5-minute sliding)
- Reconciliation-break detection using a stream-stream join between debits and settlements
- Live failure prediction with a Spark MLlib model, using no leaked features
- Automatic alerts and a circuit-breaker flag in HBase for failing banks
- Bronze, Silver, Gold ETL into DuckDB, and a live Streamlit dashboard

## Architecture

Simulator -> Kafka -> Spark Structured Streaming (3 queries) -> HBase (live store)
Kafka -> cold storage -> ETL -> DuckDB (analytics) -> Streamlit dashboard

## Stack

Python, Apache Kafka, Apache Spark (Structured Streaming, MLlib), Apache HBase, DuckDB, Streamlit, Docker

## Run

    docker compose up -d
    python simulator.py
    .\run_spark.ps1 query_a.py      # also query_b.py, query_c.py
    python monitoring.py
    streamlit run app.py            # http://localhost:8501

