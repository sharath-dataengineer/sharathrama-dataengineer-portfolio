from iceberg_health.analyzers import HealthScorer, TableStats


def test_health_score_needs_attention():
    stats = TableStats(
        table_name="analytics.gold.orders",
        file_count=1000,
        total_size_bytes=100 * 1024**3,
        small_file_count=800,
        snapshot_count=600,
        metadata_size_bytes=15 * 1024 * 1024,
        partition_file_counts={"dt=2024-01-15": 500, "dt=2024-01-16": 100},
    )
    report = HealthScorer().evaluate(stats)
    assert report.score < 65
    assert report.status == "NEEDS_ATTENTION"
    assert any(f.analyzer == "small_files" for f in report.findings)
    assert len(report.recommendations) >= 1
