"""Freshness SLA monitor for lakehouse tables."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Optional


class SLATier(str, Enum):
    GOLD = "gold"
    SILVER = "silver"
    BRONZE = "bronze"


TIER_THRESHOLDS = {
    SLATier.GOLD: timedelta(hours=1),
    SLATier.SILVER: timedelta(hours=6),
    SLATier.BRONZE: timedelta(hours=24),
}


@dataclass(frozen=True)
class TableWatermark:
    """Last successful write timestamp for a table or partition."""

    table: str
    partition: Optional[str]
    watermark: datetime
    owner: str
    tier: SLATier


@dataclass(frozen=True)
class FreshnessResult:
    table: str
    partition: Optional[str]
    tier: SLATier
    watermark: datetime
    sla_deadline: datetime
    is_fresh: bool
    lag: timedelta
    owner: str

    def to_event(self) -> dict:
        return {
            "event": "freshness.check",
            "table": self.table,
            "partition": self.partition,
            "tier": self.tier.value,
            "is_fresh": self.is_fresh,
            "lag_seconds": int(self.lag.total_seconds()),
            "owner": self.owner,
        }


class FreshnessMonitor:
    """Evaluates table watermarks against tiered SLAs."""

    def __init__(self, now: Optional[datetime] = None) -> None:
        self._now = now or datetime.now(timezone.utc)

    def evaluate(self, watermark: TableWatermark) -> FreshnessResult:
        threshold = TIER_THRESHOLDS[watermark.tier]
        deadline = self._now - threshold
        is_fresh = watermark.watermark >= deadline
        lag = self._now - watermark.watermark
        return FreshnessResult(
            table=watermark.table,
            partition=watermark.partition,
            tier=watermark.tier,
            watermark=watermark.watermark,
            sla_deadline=deadline,
            is_fresh=is_fresh,
            lag=lag,
            owner=watermark.owner,
        )

    def evaluate_batch(self, watermarks: list[TableWatermark]) -> list[FreshnessResult]:
        return [self.evaluate(w) for w in watermarks]

    def breaches(self, watermarks: list[TableWatermark]) -> list[FreshnessResult]:
        return [r for r in self.evaluate_batch(watermarks) if not r.is_fresh]
