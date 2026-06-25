# Iceberg Health Monitor

> Open-source utility that scores Apache Iceberg table health and recommends optimizations before small files, snapshot explosion, and metadata bloat degrade production workloads.

[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](./pyproject.toml)
[![CLI](https://img.shields.io/badge/interface-CLI-green)](./docs/operational-guide.md)
[![REST API](https://img.shields.io/badge/interface-REST-green)](./docs/operational-guide.md)

## Problem

Iceberg tables degrade silently:

| Symptom | Impact |
|---------|--------|
| Small files | Slow planning, high executor overhead |
| Partition skew | Straggler tasks, wasted compute |
| Metadata growth | Commit latency, metastore pressure |
| Snapshot explosion | Storage cost, slower time-travel |
| Stale partitions | Incorrect query results |
| Missing compaction | Read amplification |

## Solution

**Iceberg Health Monitor** scans table metadata and produces:

- **Health Score** (0–100) per table
- **Findings** with severity
- **Recommendations** (compaction, snapshot expiry, partition redesign)

## Architecture

```mermaid
flowchart TB
    subgraph Interfaces
        CLI[CLI]
        API[REST API]
        DASH[Dashboard]
    end
    subgraph Core
        SCAN[Table Scanner]
        ANALYZERS[Analyzer Pipeline]
        SCORE[Health Scorer]
    end
    subgraph Analyzers
        SF[Small Files]
        CP[Compaction]
        PS[Partition Skew]
        MG[Metadata Growth]
        SS[Snapshot Explosion]
        SP[Stale Partitions]
    end
    subgraph Storage
        CAT[Iceberg Catalog]
        S3[Object Store]
    end
    CLI --> SCAN
    API --> SCAN
    DASH --> API
    SCAN --> CAT
    SCAN --> S3
    SCAN --> ANALYZERS
    ANALYZERS --> SF & CP & PS & MG & SS & SP
    ANALYZERS --> SCORE
```

## Example Output

```
Table: analytics.gold.orders
Health Score: 62/100 (NEEDS_ATTENTION)

Findings:
  [HIGH] Small files: 78% of files < 32 MB (target: 128-256 MB)
  [MED]  Snapshot count: 847 (recommend expire_snapshots)
  [MED]  Partition skew: dt=2024-01-15 has 4.2x median file count
  [LOW]  Metadata size: 12 MB (within threshold)

Recommendations:
  1. Run rewrite_data_files targeting files < 64 MB
  2. expire_snapshots older_than 7d, retain_last 10
  3. Consider daily partition instead of hourly for dt
```

## Components

| Analyzer | Detects |
|----------|---------|
| `SmallFilesAnalyzer` | Files below target size threshold |
| `CompactionAnalyzer` | Compaction opportunity score |
| `PartitionSkewAnalyzer` | Hot partitions vs median |
| `MetadataGrowthAnalyzer` | Manifest and metadata file growth |
| `SnapshotExplosionAnalyzer` | Excessive snapshot retention |
| `StalePartitionsAnalyzer` | Partitions with no recent commits |

## Documentation

- [Operational Guide](./docs/operational-guide.md)
- [Architecture](./architecture/architecture.md)
- [REST API](./api/openapi.yaml)

## Author

**Sharath Rama** — Iceberg · Spark · Lakehouse operations
