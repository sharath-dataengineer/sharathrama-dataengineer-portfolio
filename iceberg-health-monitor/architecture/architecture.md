# Iceberg Health Monitor Architecture

## Scan Pipeline

1. Load table metadata via catalog (REST/Hive/Glue)
2. Read manifest files — aggregate file sizes, partition distribution
3. Run analyzer pipeline (parallel, stateless)
4. Compute weighted health score
5. Emit report (CLI JSON / API / metrics)

## Deployment

| Mode | Use Case |
|------|----------|
| CLI | Engineer ad-hoc checks, CI gates |
| API | Platform integration, dashboards |
| Scheduled | Airflow weekly scans across catalog |

## Health Score Formula

Start at 100, deduct per finding severity:

| Severity | Penalty |
|----------|---------|
| LOW | -2 |
| MEDIUM | -8 |
| HIGH | -15 |
| CRITICAL | -25 |

Status bands: HEALTHY (≥85), ACCEPTABLE (≥65), NEEDS_ATTENTION (<65).
