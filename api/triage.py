import hmac
import os
from typing import Annotated
from uuid import NAMESPACE_URL, UUID, uuid5

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from pydantic import BaseModel, Field
from psycopg2.extras import Json, RealDictCursor

from db.connection import get_db_connection, log_event
from staysync_triage import TRIAGE_JOB_TYPE


OBJECT_ID = r"^[a-f0-9]{24}$"
STATUS_FIELDS = "id, status, worker_id, attempts, created_at, claimed_at, finished_at"


def require_staysync(authorization: Annotated[str, Header()] = ""):
    token = os.environ.get("KRONOS_SERVICE_TOKEN")
    if not token:
        raise HTTPException(status_code=404, detail="Integration unavailable")
    if not hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode()):
        raise HTTPException(status_code=401, detail="Invalid service credentials")


router = APIRouter(prefix="/internal/triage/jobs", dependencies=[Depends(require_staysync)])


class TriageRequest(BaseModel):
    stay_id: str = Field(pattern=OBJECT_ID)
    complaint_id: str = Field(pattern=OBJECT_ID)
    request_id: UUID


@router.post("", status_code=202)
def enqueue_triage(request: TriageRequest):
    request_id = str(request.request_id)
    key = uuid5(NAMESPACE_URL, f"staysync/triage/{request.stay_id}/{request.complaint_id}/{request_id}")
    with get_db_connection() as conn, conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            f"""
            INSERT INTO jobs (type, payload, triage_key)
            VALUES (%s, %s, %s)
            ON CONFLICT (triage_key) DO NOTHING
            RETURNING {STATUS_FIELDS}
            """,
            (TRIAGE_JOB_TYPE, Json(request.model_dump(mode="json")), str(key)),
        )
        if job := cur.fetchone():
            log_event(conn, job["id"], "submitted")
            return {**job, "request_id": request_id}

        cur.execute(f"SELECT {STATUS_FIELDS} FROM jobs WHERE triage_key = %s", (str(key),))
        return {**cur.fetchone(), "request_id": request_id}


@router.get("/{job_id}")
def triage_status(
    job_id: int,
    stay_id: Annotated[str, Query(pattern=OBJECT_ID)],
    complaint_id: Annotated[str, Query(pattern=OBJECT_ID)],
):
    with get_db_connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            f"""
            SELECT {STATUS_FIELDS}, payload->>'request_id' AS request_id
            FROM jobs
            WHERE id = %s AND type = %s
                AND payload->>'stay_id' = %s AND payload->>'complaint_id' = %s
            """,
            (job_id, TRIAGE_JOB_TYPE, stay_id, complaint_id),
        )
        job = cur.fetchone()
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job
