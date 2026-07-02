# SOP: Microspace Data Pipelines

## Daily vendor ingest
1. Confirm vendor file landed in SFTP / handoff location.
2. Trigger `ingest_vendor_planogram` (scheduled 02:00 UTC).
3. Monitor Airflow task `upload_bronze` → MinIO path `bronze/planograms/{date}/`.

## Validate and stage
1. Run `validate_and_stage` after ingest completes.
2. Check `planogram_quarantine` for rejected rows; notify vendor if > threshold.
3. Confirm `planogram_staging` row count matches vendor manifest.

## Promote to serving
1. Run `promote_to_serving` — submits Flink batch + stream jobs.
2. Verify Flink job success in UI (:8081).
3. Spot-check API: `GET /api/clubs/1234/planograms/PG-DAIRY-01/fixtures`.

## TWCS maintenance
- Monitor `space_change_history` compaction backlog weekly.
- Repair nodes per Cassandra ops calendar.
