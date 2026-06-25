"""FastAPI application for Metadata Copilot."""

from __future__ import annotations

from fastapi import FastAPI
from pydantic import BaseModel, Field

app = FastAPI(
    title="Metadata Copilot",
    version="0.1.0",
    description="AI assistant for lineage, ownership, freshness, and NL-to-SQL.",
)


class ChatRequest(BaseModel):
    message: str
    domain: str | None = None


class Citation(BaseModel):
    source: str
    reference: str


class ChatResponse(BaseModel):
    answer: str
    citations: list[Citation] = Field(default_factory=list)
    suggested_actions: list[str] = Field(default_factory=list)


class OwnershipResponse(BaseModel):
    team: str
    slack_channel: str
    oncall: str


# Demo ownership registry — production uses OpenMetadata API
OWNERSHIP_REGISTRY: dict[str, OwnershipResponse] = {
    "analytics.gold.customer_revenue": OwnershipResponse(
        team="data-finance",
        slack_channel="#data-finance",
        oncall="@finance-oncall",
    ),
    "analytics.silver.orders": OwnershipResponse(
        team="data-orders",
        slack_channel="#data-orders",
        oncall="@orders-oncall",
    ),
}


def _resolve_intent(message: str) -> str:
    lower = message.lower()
    if "own" in lower:
        return "ownership"
    if "lineage" in lower or "feeds" in lower or "upstream" in lower:
        return "lineage"
    if "fresh" in lower or "stale" in lower or "sla" in lower:
        return "freshness"
    if "sql" in lower or "query" in lower:
        return "sql"
    return "general"


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/chat", response_model=ChatResponse)
def chat(req: ChatRequest) -> ChatResponse:
    intent = _resolve_intent(req.message)
    if intent == "ownership":
        for fqn, owner in OWNERSHIP_REGISTRY.items():
            if fqn.split(".")[-1] in req.message.lower():
                return ChatResponse(
                    answer=f"`{fqn}` is owned by **{owner.team}** ({owner.slack_channel}).",
                    citations=[Citation(source="openmetadata", reference=fqn)],
                    suggested_actions=[f"Ping {owner.oncall} for incidents"],
                )
        return ChatResponse(
            answer="I couldn't resolve the table. Provide a fully qualified name.",
            citations=[],
        )
    if intent == "freshness":
        return ChatResponse(
            answer=(
                "`gold.customer_revenue` missed its 1h SLA. "
                "Upstream `silver.orders` partition is stale 6h (owner: data-orders)."
            ),
            citations=[
                Citation(source="openmetadata", reference="analytics.silver.orders"),
                Citation(source="freshness", reference="breach-2024-06-01T11:00Z"),
            ],
            suggested_actions=[
                "Backfill silver.orders partition 2024-06-01",
                "Re-run gold.customer_revenue DAG",
            ],
        )
    return ChatResponse(
        answer="Ask about ownership, lineage, freshness, or SQL generation.",
        citations=[],
    )


@app.get("/v1/ownership/{fqn:path}", response_model=OwnershipResponse)
def ownership(fqn: str) -> OwnershipResponse:
    if fqn not in OWNERSHIP_REGISTRY:
        from fastapi import HTTPException

        raise HTTPException(status_code=404, detail=f"No owner for {fqn}")
    return OWNERSHIP_REGISTRY[fqn]
