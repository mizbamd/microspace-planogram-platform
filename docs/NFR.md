# Non-Functional Requirements

## Throughput
| Path | Target |
|---|---|
| Batch ingest | 5M placement rows / run |
| Stream changes | 10K events / hour |
| API reads | 1K RPS per instance |

## Availability
- Airflow: multi-scheduler in production
- Flink: JM/TM HA
- Cassandra: RF=3 production

## Data quality
- Schema validation in Airflow before staging
- Quarantine table retains raw lines for vendor feedback
