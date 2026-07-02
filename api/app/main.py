from __future__ import annotations

import os
from datetime import date, datetime
from typing import Optional

from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "localhost")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "microspace")

app = FastAPI(
    title="microspace-planogram-platform",
    description="Read API for item × club × fixture planogram placements",
    version="1.0.0",
)


class PlacementResponse(BaseModel):
    club_nbr: int
    planogram_id: str
    fixture_id: str
    item_nbr: int
    shelf_position: int
    facings: int
    segment: Optional[str] = None
    effective_date: Optional[date] = None
    last_updated: Optional[datetime] = None


class HistoryEntry(BaseModel):
    changed_at: datetime
    change_type: str
    fixture_id: str
    planogram_id: str
    shelf_position: int
    facings: int


class PipelineTriggerResponse(BaseModel):
    status: str
    detail: str


def _session():
    cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
    return cluster, cluster.connect(KEYSPACE)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/clubs/{club_nbr}/planograms/{planogram_id}/fixtures", response_model=list[PlacementResponse])
def fixtures_by_planogram(club_nbr: int, planogram_id: str):
    cluster, session = _session()
    try:
        rows = session.execute(
            SimpleStatement(
                """
                SELECT club_nbr, planogram_id, fixture_id, item_nbr, shelf_position, facings, segment, effective_date, last_updated
                FROM fixture_placement_by_club
                WHERE club_nbr = %s AND planogram_id = %s
                """
            ),
            (club_nbr, planogram_id),
        )
        return [_row_to_placement(row) for row in rows]
    finally:
        cluster.shutdown()


@app.get("/api/clubs/{club_nbr}/items/{item_nbr}/placement", response_model=list[PlacementResponse])
def placement_by_item(club_nbr: int, item_nbr: int):
    cluster, session = _session()
    try:
        rows = session.execute(
            SimpleStatement(
                """
                SELECT club_nbr, item_nbr, fixture_id, planogram_id, shelf_position, facings, effective_date, last_updated
                FROM item_placement_by_club_item
                WHERE club_nbr = %s AND item_nbr = %s
                """
            ),
            (club_nbr, item_nbr),
        )
        results = []
        for row in rows:
            results.append(
                PlacementResponse(
                    club_nbr=row.club_nbr,
                    planogram_id=row.planogram_id,
                    fixture_id=row.fixture_id,
                    item_nbr=row.item_nbr,
                    shelf_position=row.shelf_position,
                    facings=row.facings,
                    effective_date=row.effective_date,
                    last_updated=row.last_updated,
                )
            )
        if not results:
            raise HTTPException(status_code=404, detail="placement not found")
        return results
    finally:
        cluster.shutdown()


@app.get("/api/clubs/{club_nbr}/items/{item_nbr}/history", response_model=list[HistoryEntry])
def placement_history(club_nbr: int, item_nbr: int, limit: int = Query(default=20, ge=1, le=100)):
    cluster, session = _session()
    try:
        rows = session.execute(
            SimpleStatement(
                """
                SELECT changed_at, change_type, fixture_id, planogram_id, shelf_position, facings
                FROM space_change_history
                WHERE club_nbr = %s AND item_nbr = %s
                LIMIT %s
                """
            ),
            (club_nbr, item_nbr, limit),
        )
        return [
            HistoryEntry(
                changed_at=row.changed_at,
                change_type=row.change_type,
                fixture_id=row.fixture_id,
                planogram_id=row.planogram_id,
                shelf_position=row.shelf_position,
                facings=row.facings,
            )
            for row in rows
        ]
    finally:
        cluster.shutdown()


@app.post("/api/admin/pipelines/trigger-ingest", response_model=PipelineTriggerResponse)
def trigger_ingest():
    return PipelineTriggerResponse(
        status="accepted",
        detail="Trigger Airflow DAG ingest_vendor_planogram via Airflow UI or scheduler",
    )


@app.post("/api/admin/pipelines/trigger-promote", response_model=PipelineTriggerResponse)
def trigger_promote():
    return PipelineTriggerResponse(
        status="accepted",
        detail="Trigger Airflow DAG promote_to_serving to run Flink batch job",
    )


def _row_to_placement(row) -> PlacementResponse:
    return PlacementResponse(
        club_nbr=row.club_nbr,
        planogram_id=row.planogram_id,
        fixture_id=row.fixture_id,
        item_nbr=row.item_nbr,
        shelf_position=row.shelf_position,
        facings=row.facings,
        segment=getattr(row, "segment", None),
        effective_date=row.effective_date,
        last_updated=row.last_updated,
    )
