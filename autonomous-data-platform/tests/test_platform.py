from datetime import datetime, timedelta, timezone

from autonomous_platform.monitors.freshness import FreshnessMonitor, SLATier, TableWatermark
from autonomous_platform.services.rca import RCAGenerator, RCASignal


def test_freshness_breach_detected():
    now = datetime(2024, 6, 1, 12, 0, tzinfo=timezone.utc)
    monitor = FreshnessMonitor(now=now)
    wm = TableWatermark(
        table="gold.customer_revenue",
        partition="2024-05-31",
        watermark=now - timedelta(hours=3),
        owner="data-finance",
        tier=SLATier.GOLD,
    )
    result = monitor.evaluate(wm)
    assert not result.is_fresh
    assert result.owner == "data-finance"


def test_rca_generates_markdown():
    gen = RCAGenerator()
    signals = [
        RCASignal(
            source="freshness_monitor",
            timestamp=datetime(2024, 6, 1, 11, 0, tzinfo=timezone.utc),
            message="SLA breach on gold.customer_revenue",
            severity="critical",
        )
    ]
    rca = gen.generate(
        incident_id="INC-001",
        table="gold.customer_revenue",
        owner="data-finance",
        signals=signals,
        upstream_tables=["silver.orders"],
    )
    md = rca.to_markdown()
    assert "gold.customer_revenue" in md
    assert "silver.orders" in md
