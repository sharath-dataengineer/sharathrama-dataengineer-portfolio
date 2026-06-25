# Operational Guide

## How Health Scanning Works

The monitor computes a composite health score (0–100) per table by evaluating five dimensions against configured thresholds. Scores are deterministic: the same table state always produces the same score, so they can be tracked over time in any metrics system (Grafana, OpenMetadata, CloudWatch).

## Integration Patterns

### CI/CD Gate

Health scores can block a pipeline promotion if a table degrades below a defined threshold. The intended pattern: scan the target table after a write, compare score against the table's SLA floor, fail the step if below threshold. This prevents a write that introduces compaction regression from silently propagating to downstream consumers.

### Scheduled Monitoring

Run weekly (or daily for high-priority gold tables) via the orchestrator of choice (Airflow, Step Functions, cron). Feed score history into a time-series store to detect gradual degradation — a table trending from 82 → 74 → 67 over three weeks is a signal before it becomes an incident.

### REST API

The scoring engine is wrapped in a REST interface (`POST /v1/scan`) so any system that can make an HTTP call can retrieve a health report. The response includes the composite score, per-dimension sub-scores, and a ranked list of recommendations.

## Remediation Reference

| Finding | Iceberg operation | Why |
|---------|------------------|-----|
| Small files (avg < 32 MB) | `rewrite_data_files` (target 128–512 MB) | Reduces file enumeration cost at planning time; cuts Catalyst's `FileSourceScanExec` overhead |
| Snapshot explosion | `expire_snapshots` + `remove_orphan_files` | Metadata read on job startup scales with snapshot count; old snapshots are wasted I/O |
| Partition skew | Redesign partition spec or salt hot keys | Skewed partitions create straggler tasks; AQE skew-join helps at read time but doesn't fix the write |
| Manifest bloat | `rewrite_manifests` | Large manifests slow listing and planning — especially costly on frequent-append tables |
| Stale compaction | Re-run compaction schedule | Compaction lag compounds — every day without compaction makes the next compaction more expensive |

## SLA Tiers

| Tier | Tables | Score floor | Scan frequency |
|------|--------|------------|----------------|
| Platinum | Executive-facing revenue facts | ≥ 80 | Daily |
| Gold | Business-critical dimensions | ≥ 70 | Weekly |
| Silver | Operational / internal | ≥ 60 | Weekly |
| Bronze | Raw / experimental | — | On-demand |
