"""RCA generator correlates signals into incident timelines."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


@dataclass
class RCASignal:
    source: str
    timestamp: datetime
    message: str
    severity: str = "info"
    metadata: dict = field(default_factory=dict)


@dataclass
class RCATimeline:
    incident_id: str
    table: str
    owner: str
    signals: list[RCASignal]
    upstream_tables: list[str]
    suggested_actions: list[str]

    def to_markdown(self) -> str:
        lines = [
            f"# RCA: {self.table}",
            f"**Incident:** `{self.incident_id}` · **Owner:** {self.owner}",
            "",
            "## Timeline",
        ]
        for s in sorted(self.signals, key=lambda x: x.timestamp):
            lines.append(
                f"- `{s.timestamp.isoformat()}` [{s.severity}] **{s.source}**: {s.message}"
            )
        lines.extend(["", "## Blast Radius (Upstream)", ""])
        for t in self.upstream_tables:
            lines.append(f"- `{t}`")
        lines.extend(["", "## Suggested Actions", ""])
        for i, action in enumerate(self.suggested_actions, 1):
            lines.append(f"{i}. {action}")
        return "\n".join(lines)


class RCAGenerator:
    """Correlates freshness, schema, and deploy signals into draft RCA."""

    def generate(
        self,
        incident_id: str,
        table: str,
        owner: str,
        signals: list[RCASignal],
        upstream_tables: Optional[list[str]] = None,
    ) -> RCATimeline:
        upstream = upstream_tables or []
        actions = self._suggest_actions(signals, upstream)
        return RCATimeline(
            incident_id=incident_id,
            table=table,
            owner=owner,
            signals=signals,
            upstream_tables=upstream,
            suggested_actions=actions,
        )

    def _suggest_actions(self, signals: list[RCASignal], upstream: list[str]) -> list[str]:
        actions: list[str] = []
        sources = {s.source for s in signals}
        if "schema_registry" in sources:
            actions.append("Review schema deploy; rollback if breaking change confirmed.")
        if "freshness_monitor" in sources and upstream:
            actions.append(f"Backfill upstream table `{upstream[0]}` and re-run downstream DAG.")
        if "cost_monitor" in sources:
            actions.append("Check for runaway Spark job; verify autoscaling bounds.")
        if not actions:
            actions.append("Inspect Airflow task logs and Spark UI for failed stage.")
        actions.append("Notify downstream consumers per comms runbook.")
        return actions
