"""Read-only operational API over the on-prem object store."""
from __future__ import annotations
import json
import os
from fastapi import FastAPI, HTTPException, Response
from minio import Minio

app = FastAPI(title="Flight Operations API", version="1.0.0")


def client() -> Minio:
    return Minio(os.environ["MINIO_ENDPOINT"], access_key=os.environ["MINIO_ACCESS_KEY"], secret_key=os.environ["MINIO_SECRET_KEY"], secure=False)


@app.get("/api/v1/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response("flight_api_up 1\n", media_type="text/plain; version=0.0.4")


@app.get("/api/v1/events")
def events(limit: int = 50) -> list[dict]:
    if not 1 <= limit <= 500:
        raise HTTPException(status_code=422, detail="limit must be between 1 and 500")
    records: list[dict] = []
    for item in client().list_objects(os.getenv("MINIO_BUCKET", "flight-lakehouse"), prefix="silver/flight_events/", recursive=True):
        response = client().get_object(os.getenv("MINIO_BUCKET", "flight-lakehouse"), item.object_name)
        try:
            records.append(json.loads(response.read()))
        finally:
            response.close()
            response.release_conn()
        if len(records) >= limit:
            break
    return records
