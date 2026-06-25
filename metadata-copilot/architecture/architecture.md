# Metadata Copilot Architecture

## Control Flow

1. **Intent classification** — Route to lineage, ownership, freshness, SQL, or docs.
2. **Retrieval** — Hybrid: BM25 over docs + embedding search over table descriptions.
3. **Tool execution** — Structured calls to OpenMetadata REST API.
4. **Synthesis** — LLM composes answer with mandatory citation blocks.
5. **Guardrails** — PII redaction, domain ACL filter, hallucination check against retrieved facts.

## Component Diagram

```mermaid
flowchart TB
    subgraph Ingestion Pipeline
        OM_SYNC[OM Entity Sync]
        EMB[Embedding Pipeline]
        VDB[(pgvector / Pinecone)]
    end
    subgraph Query Path
        API[FastAPI]
        INTENT[Intent Classifier]
        HYBRID[Hybrid Retriever]
        AGENT[Agent Loop]
    end
    OM[OpenMetadata] --> OM_SYNC --> VDB
    API --> INTENT --> AGENT
    AGENT --> HYBRID --> VDB
    AGENT --> OM
```

## OpenMetadata Integration

| Entity | Use |
|--------|-----|
| Tables | FQN resolution, schema context |
| Lineage | Upstream/downstream graphs |
| Tags | PII / domain classification |
| Ownership | Team routing in answers |

## Vector Index Schema

```json
{
  "id": "table.gold.customer_revenue",
  "type": "table",
  "text": "Daily revenue by customer. Owner: data-finance. Tier: gold.",
  "embedding": "[...]",
  "metadata": {"fqn": "analytics.gold.customer_revenue", "domain": "finance"}
}
```

## Mockup: Chat UI

```
┌─────────────────────────────────────────────────────────┐
│ Metadata Copilot                              [finance] │
├─────────────────────────────────────────────────────────┤
│ You: Why did customer_revenue freshness fail?           │
│                                                         │
│ Copilot:                                                │
│ ┌─────────────────────────────────────────────────────┐ │
│ │ gold.customer_revenue missed its 1h SLA.            │ │
│ │ Root cause: silver.orders partition 2024-06-01       │ │
│ │ stale 6h (owner: @data-orders).                    │ │
│ │                                                     │ │
│ │ Citations:                                          │ │
│ │ • OpenMetadata: analytics.silver.orders             │ │
│ │ • Freshness API: breach at 2024-06-01T11:00Z       │ │
│ └─────────────────────────────────────────────────────┘ │
│ [Show lineage] [Generate backfill SQL] [Notify owner]   │
└─────────────────────────────────────────────────────────┘
```

See `assets/chat-mockup.txt` for ASCII mockup source.
