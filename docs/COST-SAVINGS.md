# Cost Savings

## Baseline: relational sharding
Sharding planogram tables across RDBMS nodes: ~$35K/month compute + DBA toil.

## With pipelines + Cassandra
| Component | Monthly |
|---|---|
| Cassandra 6-node | $8K |
| Flink + Airflow (K8s) | $4K |
| MinIO (on-prem) | $1K |

**Estimated savings ~$22K/month** plus faster vendor file turnaround (category manager productivity).
