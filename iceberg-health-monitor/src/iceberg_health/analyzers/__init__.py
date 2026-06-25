"""Health analyzers for Iceberg table metadata."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class Severity(str, Enum):
    LOW = "LOW"
    MEDIUM = "MED"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


@dataclass(frozen=True)
class Finding:
    analyzer: str
    severity: Severity
    message: str
    metric: float | None = None


@dataclass
class TableStats:
    """Aggregated stats from Iceberg metadata scan."""

    table_name: str
    file_count: int
    total_size_bytes: int
    small_file_count: int  # files < 32 MB
    snapshot_count: int
    metadata_size_bytes: int
    partition_file_counts: dict[str, int] = field(default_factory=dict)
    oldest_partition_days: dict[str, int] = field(default_factory=dict)

    @property
    def small_file_ratio(self) -> float:
        if self.file_count == 0:
            return 0.0
        return self.small_file_count / self.file_count

    @property
    def avg_file_size_bytes(self) -> float:
        if self.file_count == 0:
            return 0.0
        return self.total_size_bytes / self.file_count


@dataclass
class HealthReport:
    table_name: str
    score: int
    status: str
    findings: list[Finding] = field(default_factory=list)
    recommendations: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "table": self.table_name,
            "score": self.score,
            "status": self.status,
            "findings": [
                {
                    "analyzer": f.analyzer,
                    "severity": f.severity.value,
                    "message": f.message,
                    "metric": f.metric,
                }
                for f in self.findings
            ],
            "recommendations": self.recommendations,
        }


class SmallFilesAnalyzer:
    TARGET_MIN_MB = 128
    SMALL_THRESHOLD_MB = 32

    def analyze(self, stats: TableStats) -> list[Finding]:
        ratio = stats.small_file_ratio
        if ratio > 0.5:
            return [
                Finding(
                    analyzer="small_files",
                    severity=Severity.HIGH,
                    message=(
                        f"{ratio:.0%} of files < {self.SMALL_THRESHOLD_MB} MB "
                        f"(target: {self.TARGET_MIN_MB}-{self.TARGET_MIN_MB * 2} MB)"
                    ),
                    metric=ratio,
                )
            ]
        if ratio > 0.25:
            return [
                Finding(
                    analyzer="small_files",
                    severity=Severity.MEDIUM,
                    message=f"{ratio:.0%} of files below {self.SMALL_THRESHOLD_MB} MB",
                    metric=ratio,
                )
            ]
        return []


class SnapshotExplosionAnalyzer:
    WARN_THRESHOLD = 200
    CRITICAL_THRESHOLD = 500

    def analyze(self, stats: TableStats) -> list[Finding]:
        count = stats.snapshot_count
        if count >= self.CRITICAL_THRESHOLD:
            return [
                Finding(
                    analyzer="snapshot_explosion",
                    severity=Severity.HIGH,
                    message=f"Snapshot count: {count} (recommend expire_snapshots)",
                    metric=float(count),
                )
            ]
        if count >= self.WARN_THRESHOLD:
            return [
                Finding(
                    analyzer="snapshot_explosion",
                    severity=Severity.MEDIUM,
                    message=f"Snapshot count: {count}",
                    metric=float(count),
                )
            ]
        return []


class PartitionSkewAnalyzer:
    SKEW_RATIO_THRESHOLD = 3.0

    def analyze(self, stats: TableStats) -> list[Finding]:
        if not stats.partition_file_counts:
            return []
        counts = list(stats.partition_file_counts.values())
        median = sorted(counts)[len(counts) // 2]
        if median == 0:
            return []
        findings = []
        for partition, count in stats.partition_file_counts.items():
            ratio = count / median
            if ratio >= self.SKEW_RATIO_THRESHOLD:
                findings.append(
                    Finding(
                        analyzer="partition_skew",
                        severity=Severity.MEDIUM,
                        message=f"Partition {partition} has {ratio:.1f}x median file count",
                        metric=ratio,
                    )
                )
        return findings


class MetadataGrowthAnalyzer:
    WARN_BYTES = 10 * 1024 * 1024  # 10 MB

    def analyze(self, stats: TableStats) -> list[Finding]:
        if stats.metadata_size_bytes >= self.WARN_BYTES:
            return [
                Finding(
                    analyzer="metadata_growth",
                    severity=Severity.MEDIUM,
                    message=f"Metadata size: {stats.metadata_size_bytes / 1024 / 1024:.1f} MB",
                    metric=float(stats.metadata_size_bytes),
                )
            ]
        return [
            Finding(
                analyzer="metadata_growth",
                severity=Severity.LOW,
                message=f"Metadata size: {stats.metadata_size_bytes / 1024 / 1024:.1f} MB (within threshold)",
                metric=float(stats.metadata_size_bytes),
            )
        ]


class HealthScorer:
    """Combines analyzer findings into 0-100 health score."""

    PENALTY = {Severity.LOW: 2, Severity.MEDIUM: 8, Severity.HIGH: 15, Severity.CRITICAL: 25}

    def __init__(self) -> None:
        self.analyzers = [
            SmallFilesAnalyzer(),
            SnapshotExplosionAnalyzer(),
            PartitionSkewAnalyzer(),
            MetadataGrowthAnalyzer(),
        ]

    def evaluate(self, stats: TableStats) -> HealthReport:
        findings: list[Finding] = []
        for analyzer in self.analyzers:
            findings.extend(analyzer.analyze(stats))

        score = 100
        for f in findings:
            score -= self.PENALTY.get(f.severity, 5)
        score = max(0, min(100, score))

        if score >= 85:
            status = "HEALTHY"
        elif score >= 65:
            status = "ACCEPTABLE"
        else:
            status = "NEEDS_ATTENTION"

        recommendations = self._recommend(findings)
        return HealthReport(
            table_name=stats.table_name,
            score=score,
            status=status,
            findings=findings,
            recommendations=recommendations,
        )

    def _recommend(self, findings: list[Finding]) -> list[str]:
        recs: list[str] = []
        analyzers = {f.analyzer for f in findings}
        if "small_files" in analyzers:
            recs.append("Run rewrite_data_files targeting files < 64 MB")
        if "snapshot_explosion" in analyzers:
            recs.append("expire_snapshots older_than 7d, retain_last 10")
        if "partition_skew" in analyzers:
            recs.append("Review partition strategy; consider salting hot keys")
        if "metadata_growth" in analyzers:
            recs.append("Run remove_orphan_files and rewrite_manifests")
        if not recs:
            recs.append("No immediate action required; continue scheduled maintenance")
        return recs
