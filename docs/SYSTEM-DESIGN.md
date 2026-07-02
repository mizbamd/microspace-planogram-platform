# System Design: microspace-planogram-platform

## 1. Problem
Planogram / microspace data is **item × club × fixture** at scale — write-heavy imports,
intraday fixture moves, and read patterns keyed by club or item. Pipelines must separate
**batch vendor files** from **stream-like placement changes**.

## 2. Pipeline stages
| Stage | Store | Owner |
|---|---|---|
| Bronze | MinIO | Airflow `ingest_vendor_planogram` |
| Staging | Postgres | Airflow `validate_and_stage` |
| Quarantine | Postgres | Same DAG (bad rows) |
| Serving | Cassandra | Flink batch job |
| History | Cassandra TWCS | Flink stream job |

## 3. Flink jobs
| Job | Input | Output |
|---|---|---|
| `FixturePlacementBatchJob` | Validated CSV | `fixture_placement_by_club`, `item_placement_by_club_item` |
| `SpaceChangeStreamJob` | Change CSV (bounded demo) | `space_change_history` |

## 4. Partition keys
- **By planogram:** `(club_nbr, planogram_id)` — walk the floor set
- **By item:** `(club_nbr, item_nbr)` — reverse lookup for replenishment
- **History:** `(club_nbr, item_nbr)` + `changed_at DESC` with TWCS compaction

## 5. ADRs
- [0001-airflow-orchestration.md](adr/0001-airflow-orchestration.md)
- [0002-flink-batch-and-stream.md](adr/0002-flink-batch-and-stream.md)
- [0003-cassandra-query-first-tables.md](adr/0003-cassandra-query-first-tables.md)
