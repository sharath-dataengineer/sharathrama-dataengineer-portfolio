# Metadata Copilot

> AI assistant for data platforms — lineage discovery, ownership lookup, freshness analysis, NL-to-SQL, and schema explanation powered by OpenMetadata + RAG.

[![API Design](https://img.shields.io/badge/docs-API%20design-blue)](./api/openapi.yaml)
[![Architecture](https://img.shields.io/badge/docs-architecture-blue)](./architecture/architecture.md)

## Problem

Data engineers and analysts lose hours navigating catalogs, Slack threads, and stale Confluence pages to answer:

- *What feeds `customer_revenue`?*
- *Who owns this table?*
- *Why did freshness fail?*
- *Show me lineage for this dashboard.*
- *Generate SQL for last week's active users.*
- *What changed in this schema last deploy?*

## Solution

**Metadata Copilot** grounds an LLM on your metadata graph (OpenMetadata), vector-indexed documentation, and operational signals—so answers are **cited**, **actionable**, and **scoped to the user's domain**.

## Architecture

```mermaid
flowchart LR
    subgraph User
        UI[Chat UI / API]
    end
    subgraph Copilot
        ORCH[Orchestrator]
        RET[Retriever]
        LLM[LLM]
        TOOLS[Tool Router]
    end
    subgraph Data
        OM[OpenMetadata API]
        VDB[(Vector DB)]
        RUN[Runbooks]
    end
    UI --> ORCH
    ORCH --> RET
    RET --> VDB
    RET --> OM
    ORCH --> LLM
    ORCH --> TOOLS
    TOOLS --> OM
    TOOLS --> RUN
```

## Capabilities

| Capability | Example Query |
|------------|---------------|
| Lineage discovery | "What upstream tables feed `gold.orders`?" |
| Impact analysis | "If I change `dim_customer`, what breaks?" |
| Ownership discovery | "Who owns `silver.clickstream`?" |
| Freshness analysis | "Why is `customer_revenue` stale?" |
| NL to SQL | "Active users last 7 days by country" |
| Documentation search | "How do we handle PII in the lakehouse?" |
| Schema explanation | "What changed in `orders` schema this week?" |
| Table recommendations | "Tables similar to `user_sessions`" |

## API Design

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/v1/chat` | POST | Natural language metadata query |
| `/v1/lineage/{fqn}` | GET | Table lineage graph |
| `/v1/ownership/{fqn}` | GET | Owner team and contacts |
| `/v1/sql/generate` | POST | NL → SQL with citations |
| `/v1/schema/{fqn}/changes` | GET | Recent schema diffs |

## Sequence: "Why did freshness fail?"

```mermaid
sequenceDiagram
    participant User
    participant API
    participant Copilot
    participant OM as OpenMetadata
    participant Freshness

    User->>API: POST /v1/chat
    API->>Copilot: Parse intent: freshness_rca
    Copilot->>OM: Get table + lineage
    Copilot->>Freshness: Latest SLA status
    Copilot->>Copilot: RAG over runbooks
    Copilot-->>API: Answer + citations
    API-->>User: Response with upstream cause
```

## Repository Layout

```
metadata-copilot/
├── README.md
├── architecture/
├── api/openapi.yaml
├── src/metadata_copilot/
│   ├── api/           # FastAPI application
│   └── retrieval/     # OpenMetadata + vector retrieval
├── docs/
├── examples/
└── assets/            # UI mockups
```

## Security

- Domain-scoped responses based on JWT claims
- Read-only metadata access by default
- SQL generation returns **draft** queries—no auto-execution

## Author

**Sharath Rama** — GenAI for Data Engineering · OpenMetadata · RAG pipelines
