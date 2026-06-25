"""REST API for Iceberg Health Monitor."""

from fastapi import FastAPI
from pydantic import BaseModel

from iceberg_health.analyzers import HealthScorer, TableStats

app = FastAPI(title="Iceberg Health Monitor API", version="0.1.0")


class ScanRequest(BaseModel):
    table: str


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/scan")
def scan(req: ScanRequest) -> dict:
    stats = TableStats(
        table_name=req.table,
        file_count=10000,
        total_size_bytes=500 * 1024**3,
        small_file_count=7800,
        snapshot_count=847,
        metadata_size_bytes=12 * 1024 * 1024,
        partition_file_counts={"dt=2024-01-15": 1680, "dt=2024-01-16": 420},
    )
    report = HealthScorer().evaluate(stats)
    return report.to_dict()
