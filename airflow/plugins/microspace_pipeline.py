"""Shared helpers for microspace Airflow DAGs."""

from __future__ import annotations

import csv
import os
from datetime import datetime
from io import StringIO
from typing import Iterable

import psycopg2
from minio import Minio

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "microspace")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "microspace-secret")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "planograms")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN",
    "postgresql://microspace:microspace@localhost:5434/microspace",
)

SAMPLE_FILE = os.getenv(
    "SAMPLE_PLANOGRAM_FILE",
    "/opt/airflow/data/samples/planogram_2026-06-01.csv",
)


def minio_client() -> Minio:
    return Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=MINIO_SECURE)


def ensure_bucket(client: Minio) -> None:
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)


def upload_sample_to_bronze(client: Minio, source_path: str, object_name: str) -> str:
    ensure_bucket(client)
    client.fput_object(MINIO_BUCKET, object_name, source_path)
    return f"s3://{MINIO_BUCKET}/{object_name}"


def download_object_text(client: Minio, object_name: str) -> str:
    response = client.get_object(MINIO_BUCKET, object_name)
    try:
        return response.read().decode("utf-8")
    finally:
        response.close()
        response.release_conn()


def parse_planogram_csv(text: str) -> tuple[list[dict], list[tuple[str, str]]]:
    reader = csv.DictReader(StringIO(text))
    valid: list[dict] = []
    quarantine: list[tuple[str, str]] = []
    for row in reader:
        try:
            _validate_row(row)
            valid.append(row)
        except ValueError as exc:
            quarantine.append((",".join(row.values()), str(exc)))
    return valid, quarantine


def _validate_row(row: dict) -> None:
    required = ["club_nbr", "planogram_id", "fixture_id", "item_nbr", "shelf_position", "facings", "effective_date"]
    for field in required:
        if not row.get(field):
            raise ValueError(f"missing field: {field}")
    club = int(row["club_nbr"])
    if club < 1 or club > 9999:
        raise ValueError("club_nbr must be 1..9999")


def load_staging(rows: Iterable[dict], source_file: str) -> int:
    conn = psycopg2.connect(POSTGRES_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE planogram_staging")
            count = 0
            for row in rows:
                cur.execute(
                    """
                    INSERT INTO planogram_staging
                    (club_nbr, planogram_id, fixture_id, item_nbr, shelf_position, facings, segment, effective_date, source_file)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (club_nbr, planogram_id, fixture_id, item_nbr) DO UPDATE
                    SET shelf_position = EXCLUDED.shelf_position,
                        facings = EXCLUDED.facings,
                        segment = EXCLUDED.segment,
                        effective_date = EXCLUDED.effective_date,
                        loaded_at = NOW()
                    """,
                    (
                        int(row["club_nbr"]),
                        row["planogram_id"],
                        row["fixture_id"],
                        int(row["item_nbr"]),
                        int(row["shelf_position"]),
                        int(row["facings"]),
                        row.get("segment"),
                        row["effective_date"],
                        source_file,
                    ),
                )
                count += 1
        conn.commit()
        return count
    finally:
        conn.close()


def load_quarantine(rows: list[tuple[str, str]], source_file: str) -> int:
    if not rows:
        return 0
    conn = psycopg2.connect(POSTGRES_DSN)
    try:
        with conn.cursor() as cur:
            for raw, reason in rows:
                cur.execute(
                    "INSERT INTO planogram_quarantine (raw_line, reason, source_file) VALUES (%s, %s, %s)",
                    (raw, reason, source_file),
                )
        conn.commit()
        return len(rows)
    finally:
        conn.close()


def bronze_object_name() -> str:
    return f"bronze/planograms/{datetime.utcnow().strftime('%Y-%m-%d')}/planogram.csv"
