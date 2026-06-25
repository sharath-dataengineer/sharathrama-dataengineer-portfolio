"""CLI for Iceberg Health Monitor."""

from __future__ import annotations

import argparse
import json
import sys

from iceberg_health.analyzers import HealthScorer, TableStats


def _demo_stats(table: str) -> TableStats:
    """Demo stats for offline usage without live catalog."""
    return TableStats(
        table_name=table,
        file_count=10000,
        total_size_bytes=500 * 1024**3,
        small_file_count=7800,
        snapshot_count=847,
        metadata_size_bytes=12 * 1024 * 1024,
        partition_file_counts={
            "dt=2024-01-14": 400,
            "dt=2024-01-15": 1680,
            "dt=2024-01-16": 420,
        },
    )


def format_text(report) -> str:
    lines = [
        f"Table: {report.table_name}",
        f"Health Score: {report.score}/100 ({report.status})",
        "",
        "Findings:",
    ]
    for f in report.findings:
        lines.append(f"  [{f.severity.value}] {f.message}")
    lines.extend(["", "Recommendations:"])
    for i, rec in enumerate(report.recommendations, 1):
        lines.append(f"  {i}. {rec}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Iceberg table health monitor")
    sub = parser.add_subparsers(dest="command", required=True)

    scan = sub.add_parser("scan", help="Scan table health")
    scan.add_argument("table", help="Fully qualified table name")
    scan.add_argument("--catalog", default="rest", help="Catalog type")
    scan.add_argument("--format", choices=["text", "json"], default="text")

    args = parser.parse_args(argv)
    if args.command == "scan":
        stats = _demo_stats(args.table)
        report = HealthScorer().evaluate(stats)
        if args.format == "json":
            print(json.dumps(report.to_dict(), indent=2))
        else:
            print(format_text(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
