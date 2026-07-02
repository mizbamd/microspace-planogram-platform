# Business Requirements: Microspace Planogram Platform

## Objective
Ingest vendor planogram files and intraday fixture changes through **governed data pipelines**
into a **query-first Cassandra** serving layer for club operations and replenishment systems.

## In scope (v1)
- Airflow DAGs: ingest, validate, promote
- Flink batch + bounded stream jobs
- Cassandra serving + TWCS history
- FastAPI read tier
- MinIO bronze (self-hosted object store)

## Out of scope (v1)
- Kafka / AWS services
- Real-time planogram authoring UI
- Multi-DC Cassandra

## Success metrics
| Metric | Target |
|---|---|
| Daily vendor file processing | < 30 min end-to-end |
| API p99 read (Cassandra hit) | < 50 ms |
| Quarantine rate | < 0.1% of rows |
| Pipeline replay | Full re-promote < 2 hours |
