# ADR 0001: Airflow for pipeline orchestration

## Status
Accepted

## Decision
Use **Apache Airflow** to orchestrate bronze ingest, validation, and Flink job submission.

## Rationale
Distinct from Kafka-stream MDM (#1) and PySpark lakehouse; models batch DAG dependencies explicitly.
